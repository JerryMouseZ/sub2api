package apicompat

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCanonicalChatTextMatchesJSONMarshal(t *testing.T) {
	for _, s := range []string{"", "plain", "中文🙂", "tab\tand\nline", "back\\slash\"text", "abc\u2028def", "abc\u2029def", "<html> & text", string([]byte{0xff})} {
		raw, err := json.Marshal(s)
		require.NoError(t, err)
		item, err := chatUserToResponses(ChatMessage{Role: "user", Content: raw}, false)
		require.NoError(t, err)
		require.Equal(t, string(raw), string(item[0].Content))
	}
	for _, raw := range []string{"", `null`, `"x" "z"`, `"\u0061"`, `"a\/b"`, `"bad\z"`, `"a<b"`, `[{"type":"text"}]`, "\"\x01\"", "\"\u2028\"", "\"\xff\""} {
		require.False(t, CanonicalChatText([]byte(raw)), raw)
	}
	require.True(t, CanonicalChatText([]byte(`"line\n中文"`)))
	for _, role := range []string{"user", "system", "developer"} {
		items, err := chatMessageToResponsesItems(ChatMessage{Role: role, Content: json.RawMessage(`"a\u0062"`)}, false)
		require.NoError(t, err)
		require.Equal(t, `"ab"`, string(items[0].Content))
		require.Equal(t, role, items[0].Role)
	}
}

func FuzzCanonicalChatText(f *testing.F) {
	for _, text := range []string{`"quoted"`, `"\u0061"`, `"text\nmore"`, `"\\\""`, `null`} {
		f.Add([]byte(text))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if !CanonicalChatText(raw) {
			return
		}
		var text string
		require.NoError(t, json.Unmarshal(raw, &text))
		expected, err := json.Marshal(text)
		require.NoError(t, err)
		require.Equal(t, expected, raw)
	})
}

func BenchmarkChatTextToResponses(b *testing.B) {
	for _, kib := range []int{512, 1331, 3072, 8192} {
		msg := ChatMessage{Role: "user", Content: json.RawMessage(`"` + strings.Repeat("x", kib*1024) + `"`)}
		b.Run(fmt.Sprintf("%dKiB", kib), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got, err := chatUserToResponses(msg, false)
				if err != nil || len(got) != 1 {
					b.Fatal("conversion failed")
				}
			}
		})
	}
}
