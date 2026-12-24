package service

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestChatValidatedIndexPlainRuns(t *testing.T) {
	for _, scan := range []struct {
		name string
		run  func([]byte) int
	}{{"generic", chatPlainStringRunGeneric}, {"native", chatPlainStringRun}} {
		t.Run(scan.name, func(t *testing.T) {
			data := bytes.Repeat([]byte{0x7f}, 260)
			for offset := 0; offset <= 129; offset++ {
				for n := 0; n <= 129; n++ {
					b := data[offset : offset+n : offset+n]
					if got := scan.run(b); got != n {
						t.Fatalf("offset %d length %d: stopped at %d", offset, n, got)
					}
					if n == 0 {
						continue
					}
					for _, c := range []byte{0, 31, '"', '\\', 0x80, 0xff} {
						b[n-1] = c
						if got := scan.run(b); got != n-1 {
							t.Fatalf("offset %d length %d byte %x: stopped at %d", offset, n, c, got)
						}
					}
					b[n-1] = 0x7f
				}
			}
			for i := 0; i <= 129; i++ {
				for c := 0; c < 256; c++ {
					data[i] = byte(c)
					want := len(data)
					if c < 32 || c >= 128 || c == '"' || c == '\\' {
						want = i
					}
					if got := scan.run(data); got != want {
						t.Fatalf("offset %d byte %x: got %d, want %d", i, c, got, want)
					}
				}
				data[i] = 0x7f
			}
		})
	}
}

// Check the standalone scanner's trust decision and the bridge's complete
// result, including original error offsets after a shortened header fails.
func checkChatIndex(t *testing.T, raw string, valid, eligible, trusted bool) {
	t.Helper()
	body := []byte(raw)
	c := new(gin.Context)
	env, ok := ParseOpenAIRequestEnvelope(body)
	require.Equal(t, valid, ok, raw)
	if ok {
		require.Equal(t, eligible, env.chat.eligible, raw)
		SetOpenAIRequestEnvelope(c, env)
	}
	var scanner chatBodyScanner
	var scanned, want apicompat.ChatCompletionsRequest
	hit := scanner.parse(body, &scanned)
	err := parseChatRequestForBridge(body, "standard", &want)
	got, actual := directChatRequest(c, body, "standard")
	require.Equal(t, err, actual, raw)
	if err != nil {
		require.Nil(t, got)
		require.False(t, hit)
		return
	}
	require.Equal(t, want, got.request, raw)
	require.Equal(t, trusted, got.plainStringsValidated, raw)
	require.Equal(t, hit && !scanner.hasUnicodeEscape, got.plainStringsValidated, raw)
	if hit {
		require.Equal(t, scanned, got.request)
		for i, m := range got.request.Messages {
			if len(m.Content) > 0 {
				require.Same(t, &scanned.Messages[i].Content[0], &m.Content[0])
				require.Equal(t, len(m.Content), cap(m.Content))
			}
		}
	}
	require.Equal(t, raw, string(body))
}

func TestChatValidatedIndexStrings(t *testing.T) {
	wrap := func(s string) string { return `{"messages":[{"role":"user","content":"` + s + `"}]}` }
	for i := 0; i <= 129; i++ {
		s := strings.Repeat("x", i)
		checkChatIndex(t, wrap(s+"\xff"+strings.Repeat("y", 130-i)), true, false, false)
		checkChatIndex(t, wrap(s+"\x7fé世界😀�"), true, true, true)
	}
	for i := 0; i < 32; i++ {
		checkChatIndex(t, wrap(string(rune(i))), false, false, false)
	}
	for _, s := range []string{"\x80", "\xc0\x80", "\xed\xa0\x80", "\xf0\x90", "\xf4\x90\x80\x80"} {
		checkChatIndex(t, wrap(s), true, false, false)
	}
	for _, s := range []string{`\u003c`, `\ud800`, `\udc00`, `\ud83d\ude00`} {
		checkChatIndex(t, wrap(s), true, true, false)
	}
	for _, s := range []string{`\q`, `\u00`, `\u0z00`, `\`} {
		checkChatIndex(t, wrap(s), false, false, false)
	}
	checkChatIndex(t, wrap(`a\/b\n\t\"\\u1234`), true, true, true)
	checkChatIndex(t, `{"messages":[{"content":"x"}],"extra":["`+"\xff"+`"]}`, true, false, false)
	checkChatIndex(t, `{"messages":[{"content":"x"}],"extra":["\u003c"]}`, true, true, false)
}

func TestChatValidatedIndexLimits(t *testing.T) {
	var keys strings.Builder
	for i := 0; i < chatIndexMaxKeysPerObject; i++ {
		keys.WriteString(`"k` + strconv.Itoa(i) + `":1,`)
	}
	prefix := `{"messages":[{"content":[{` + keys.String()
	checkChatIndex(t, strings.TrimSuffix(prefix, ",")+`}]}]}`, true, true, true)
	checkChatIndex(t, prefix+`"extra":1}]}]}`, true, false, true)
	checkChatIndex(t, prefix+`"k0":1}]}]}`, true, false, false)

	for _, count := range []int{chatIndexMaxMessages, chatIndexMaxMessages + 1} {
		raw := `{"messages":[` + strings.Repeat(`{"content":"x"},`, count-1) + `{"content":"last"}]}`
		checkChatIndex(t, raw, true, count == chatIndexMaxMessages, true)
		env := ParseOpenAIRequestEnvelopeValidated([]byte(raw))
		require.Len(t, env.chat.spans, chatIndexMaxMessages)
	}
}

func TestChatValidatedIndexShape(t *testing.T) {
	for _, raw := range []string{
		" \t\r\n" + `{"messages":[]}` + "\n",
		`{"stream":false,"messages":[{"content":[{"text":"xy","type":"text"}]},{"role":"user","content":"zz"}],"extra":[-1.23e+5,true,false]}`,
		`{"a":0,"b":0,"c":0,"d":0,"e":0,"f":0,"g":0,"h":0,"i":0,"messages":[]}`,
		`{"messages":[` + strings.Repeat(`{"content":"a"},`, 9) + `{"content":"b"}]}`,
	} {
		checkChatIndex(t, raw, true, true, true)
	}
	for _, raw := range []string{
		`{}`, `[]`, `{"Messages":[]}`, `{"mess\u0061ges":[]}`, `{"messages":[],"messages":[]}`,
		`{"messages":{}}`, `{"messages":[[]]}`, `{"messages":[{"content":null}]}`,
		`{"messages":[{"content":42}]}`, `{"messages":[{"Content":"x"}]}`,
		`{"messages":[{"con\u0074ent":"x"}]}`, `{"messages":[{"content":"a","content":"b"}]}`,
		`{"messages":[{"content":[{"n":1,"n":2}]}]}`, `{"messages":[{"content":[{"Key":1}]}]}`,
		`{"messages":[],"extra":{"中文":0}}`, `{"messages":[],"a":null}`,
		`{"messages":[],"a":0,"b":0,"c":0,"d":0,"e":0,"f":0,"g":0,"h":0,"i":0,"i":1}`,
		`{"messages":[],"a":0,"b":0,"c":0,"d":0,"e":0,"f":0,"g":0,"h":0,"i":0,"a":1}`,
	} {
		checkChatIndex(t, raw, true, false, false)
	}
	for _, raw := range []string{
		`{"messages":[],"a":01}`, `{"messages":[],"a":1e-}`, `{"messages":[],"a":tru}`,
		`{"messages":[]}` + "\v", `{"messages":[]}` + "{}", `{"messages":[{"content":"a"},]}`,
		`{"stream":3,"messages":[{"content":"\q"}]}`,
	} {
		checkChatIndex(t, raw, false, false, false)
	}
	checkChatIndex(t, `{"messages":[{"content":"long enough to change offsets","role":1}]}`, true, true, false)
	checkChatIndex(t, `{"messages":[{"role":"assistant"}]}`, true, false, true)
	for _, depth := range []int{128, 129, 10000} {
		raw := `{"messages":[],"deep":` + strings.Repeat("[", depth-1) + "1" + strings.Repeat("]", depth-1) + "}"
		checkChatIndex(t, raw, true, depth <= 128, depth <= 128)
	}
}

func TestChatValidatedIndexIsolation(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"abc"}]}`)
	c := new(gin.Context)
	env := ParseOpenAIRequestEnvelopeValidated(body)
	SetOpenAIRequestEnvelope(c, env)
	get := func(c *gin.Context, body []byte, mode string) *directChatEntry {
		entry, err := directChatRequest(c, body, mode)
		require.NoError(t, err)
		return entry
	}
	first := get(c, body, "standard")
	rewritten := bytes.Replace(body, []byte("abc"), []byte("a\xffc"), 1)
	require.Nil(t, OpenAIRequestEnvelopeFromGin(c, rewritten))
	require.Nil(t, OpenAIRequestEnvelopeFromGin(c, body[:len(body)-1]))
	second := get(c, rewritten, "standard")
	require.False(t, second.plainStringsValidated)
	require.Equal(t, "\"a\xffc\"", string(second.request.Messages[0].Content))
	kimi := get(c, body, PlatformKimi)
	require.False(t, kimi.plainStringsValidated)
	require.NotSame(t, &first.request.Messages[0].Content[0], &kimi.request.Messages[0].Content[0])
	require.Same(t, first, get(c, body, "standard"))
	other := new(gin.Context)
	SetOpenAIRequestEnvelope(other, env)
	require.NotSame(t, first, get(other, body, "standard"))
	require.Equal(t, `"abc"`, string(first.request.Messages[0].Content))
}

func TestChatValidatedIndexWire(t *testing.T) {
	wire := func(entry *directChatEntry) []byte {
		header, err := apicompat.ChatCompletionsToResponsesWithoutInput(&entry.request, 0)
		require.NoError(t, err)
		encoded, err := json.Marshal(directChatHeader{ResponsesRequest: header})
		require.NoError(t, err)
		out, err := marshalDirectChatMessages(encoded, entry.request.Messages, false, entry.plainStringsValidated)
		require.NoError(t, err)
		return out
	}
	for _, last := range []string{`hello <&> 世界\n`, `\ud800\u003c`, "hi\xff"} {
		body := []byte(`{"model":"gpt-5.4","messages":[{"role":"system","content":"Summarize."},{"role":"user","content":"Compare readings."},{"role":"assistant","content":"Send the observations."},{"role":"user","content":"` + last + `"}]}`)
		var reference apicompat.ChatCompletionsRequest
		require.NoError(t, parseChatRequestForBridge(body, "standard", &reference))
		full, err := apicompat.ChatCompletionsToResponsesWithMinOutputTokens(&reference, 0)
		require.NoError(t, err)
		converted, err := marshalDirectChatWire(directChatHeader{ResponsesRequest: full}, full.Input, true)
		require.NoError(t, err)
		// The full converter HTML-escapes text. For exact bytes compare
		// against the original direct bridge without an envelope.
		standalone, err := directChatRequest(nil, body, "standard")
		require.NoError(t, err)
		c := new(gin.Context)
		SetOpenAIRequestEnvelope(c, ParseOpenAIRequestEnvelopeValidated(body))
		entry, err := directChatRequest(c, body, "standard")
		require.NoError(t, err)
		got := wire(entry)
		require.Equal(t, wire(standalone), got)
		require.JSONEq(t, string(converted), string(got))
	}
}

func BenchmarkChatValidatedIndex1370KB(b *testing.B) {
	body := distillBenchmarkBody(b)
	for _, name := range []string{"Fused", "IndexHit", "ScannerFallback"} {
		b.Run(name, func(b *testing.B) {
			env, ok := ParseOpenAIRequestEnvelope(body)
			if !ok || !env.chat.eligible {
				b.Fatal("fixture not indexed")
			}
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c := new(gin.Context)
				if name == "Fused" {
					env, _ = ParseOpenAIRequestEnvelope(body)
				}
				if name != "ScannerFallback" {
					SetOpenAIRequestEnvelope(c, env)
				}
				entry, err := directChatRequest(c, body, "standard")
				if err != nil || !entry.plainStringsValidated || len(entry.request.Messages) != 4 {
					b.Fatal("parse failed", err)
				}
			}
		})
	}
}
