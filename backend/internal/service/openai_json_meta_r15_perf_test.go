//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func r15ReadPaths(tb testing.TB, body []byte, env *OpenAIRequestEnvelope) map[string]func() {
	tb.Helper()
	ctx := WithOpenAIRequestEnvelope(tb.Context(), env)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", nil)
	svc := new(OpenAIGatewayService)
	account := &Account{Platform: PlatformDeepseek}
	ingress := func(ctx context.Context) func() {
		return func() {
			got, out, err := svc.PrepareDeepseekFileIngress(ctx, PlatformDeepseek, APIProtocolChatCompletions, 1, body)
			if err != nil || got != ctx || &out[0] != &body[0] {
				tb.Fatal("unexpected file ingress rewrite", err)
			}
		}
	}
	return map[string]func(){
		"FileIngressCached":   ingress(ctx),
		"FileIngressUncached": ingress(tb.Context()),
		"WireFiles": func() {
			if withDeepseekWireFiles(req, account, APIProtocolChatCompletions, body) != req {
				tb.Fatal("unexpected wire file")
			}
		},
		"OpenCode": func() {
			if openCodeSessionIDFromPayload(body) != "synthetic" {
				tb.Fatal("missing session")
			}
		},
		"DeepSeekFilter": func() {
			if out := filterDeepSeekRequest(body, nil); &out[0] != &body[0] {
				tb.Fatal("unexpected rewrite")
			}
		},
	}
}

func BenchmarkJSONMetaR15(b *testing.B) {
	// Forwarding only needs fresh contexts, with no routes or middleware.
	var engine gin.Engine
	small := distillBenchmarkBody(b)
	large := bytes.Replace(small, []byte(`"}]}`), []byte(strings.Repeat("x", 24*(1<<20)/10-len(small))+`"}]}`), 1)
	for _, fixture := range []struct {
		name string
		body []byte
	}{
		{"1370KB", small}, {"2.4MiB", large},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			body := fixture.body
			env, ok := ParseOpenAIRequestEnvelope(body)
			if !ok || !env.MessagesPlainTextOnly {
				b.Fatal("expected plain messages")
			}
			for name, run := range r15ReadPaths(b, body, env) {
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(len(body)))
					for b.Loop() {
						run()
					}
				})
			}
			for _, variant := range []string{"Cached", "Uncached", "NullTemperature"} {
				b.Run("Forward"+variant, func(b *testing.B) {
					p := body
					if variant == "NullTemperature" {
						p = bytes.Replace(body, []byte(`"stream":false`), []byte(`"stream":false,"temperature":null`), 1)
					}
					cached, ok := ParseOpenAIRequestEnvelope(p)
					if !ok {
						b.Fatal("invalid fixture")
					}
					svc := &OpenAIGatewayService{cfg: structuredInputRetryTestConfig(), httpUpstream: distillBenchUpstream{}}
					account := structuredInputRetryTestAccount()
					b.ReportAllocs()
					b.SetBytes(int64(len(p)))
					for b.Loop() {
						w := httptest.NewRecorder()
						c := gin.CreateTestContextOnly(w, &engine)
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(p))
						if variant != "Uncached" {
							SetOpenAIRequestEnvelope(c, cached)
						}
						result, err := svc.ForwardAsChatCompletions(c.Request.Context(), c, account, p, "synthetic", "")
						if err != nil || result == nil || result.Usage.OutputTokens != 2 || w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "summary") {
							b.Fatal("forward failed", err)
						}
					}
				})
			}
		})
	}
}

func checkR15Parity(t *testing.T, body []byte) {
	t.Helper()
	for _, deepseek := range []bool{false, true} {
		for _, catalogs := range []bool{false, true} {
			want, response := r15BaseScan(body, deepseek, catalogs)
			got, actual := scanDeepSeekObjectFast(body, deepseek, catalogs)
			if got != want || actual != response {
				t.Fatalf("deepseek=%t catalogs=%t got (%t,%t), want (%t,%t) for %.2048q", deepseek, catalogs, got, actual, want, response, body)
			}
		}
	}
}

func r15Seeds() []string {
	return []string{
		`{}`, `[]`, `{"response":null,"response":{},"title":{},"safety_check":{}}`,
		`{"response":{},"title":false}`, `{"RESPONSE":{},"response":null}`, `{"x\n":1}`,
		`{"tİtle":1,"İnput":[{"type":"additional_tools","tools":[{"type":"deepseek_read_url"}]}],"tools":[{"parameters":{"\u0061":1}}]}`,
		`{"meſsages":[{"toolſ":[{"type":"deepseek_web_search"}],"role":"system"}]}`,
		`{"tİtle":0,"messages":[{"role\n":"user","content":"hi"}]}`,
		`{"messages":[{"role\n":"user"},{"content":"use deepseek_ model"}]}`,
		`{"messages":[{"role":"user","content":"deepseek_","parameters":{"\u0061":1}}]}`,
		`{"messages":[{"content":"deepseek_","role":"system","tools":[{"type\n":"x"}]}]}`,
		`{"messages":[{"role":"system","role":"user","content":null,"content":"hi","tools":[],"tools":[{"type":"deepseek_read_url"}]}]}`,
		`{"input":[null,[],{"tools":[{"type":"deepseek_read_url"}],"type":"message"},{"type":"additional_tools"}]}`,
		`{"input":[{"tools":[{"type":"deepseek_read_url"}],"type":"tool_search_output","type":"message"}]}`,
		`{"input":[{"type":"addi\u0074ional_tools","tools":[{"type":"d\u0065epseek_read_url"}]}]}`,
		`{"tools":[{"type\n":"function"}],"tools":[{"type":"function","name":"deepseek_"}]}`,
		`{"tools":[{"children":[{"type\n":"x"}],"type":"namespace","name":"deepseek_"}]}`,
		`{"tools":[{"type":"function","type":"namespace","children":[],"TOOLS":[{"Type":"deepseek_read_url"}]}]}`,
		`{"tools":[{"type":"namespace","children":[{"type":"function"}]},{"tools":[{"type":"deepseek_read_url"}]}]}`,
		`{"metadata":{},"metadata":{"user_id":"a"},"prompt_cache_key":"first","prompt_cache_key":"last"}`,
		`{"r\u0065sponse":{},"tools":[]}`, `{"λ\n":1}`, `{"\ud800":0}`,
		`{"\u123Z":0}`, `{"bad\q":false}`, `{"response":{},"messages":[{"content":"\q"}]}`,
		`{"tools":`, `{"messages":[{},]}`, `{"response":{}} trailing`,
		"{\"\xff\":1,\"input\":[]}", "{\"\x1f\":1}", "{\"input\":\"\x00\xff\"}",
	}
}

func FuzzJSONMetaR15(f *testing.F) {
	for _, s := range r15Seeds() {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		checkR15Parity(t, body)
		if got, want := jsonMetaQuoteEnd(body, 0), r15BaseQuoteEnd(body, 0); got != want {
			t.Fatalf("quote end %d, want %d", got, want)
		}
	})
}

func TestJSONMetaR15Matrix(t *testing.T) {
	for _, s := range r15Seeds() {
		checkR15Parity(t, []byte(s))
	}
	for _, depth := range []int{31, 32, 33} {
		for _, leaf := range []string{
			`{"type":"function"}`,
			`{"type":"function","name":"deepseek_"}`,
			`{"type":"deepseek_web_search"}`,
			`{"type":"function","parameters":{"\u0061":1}}`,
		} {
			nested := strings.Repeat(`{"children":[`, depth) + leaf + strings.Repeat(`],"type":"namespace"}`, depth)
			for _, format := range []string{
				`{"tools":[%s]}`,
				`{"messages":[{"tools":[%s],"role":"system"}]}`,
				`{"input":[{"type":"additional_tools","tools":[%s]}]}`,
			} {
				checkR15Parity(t, []byte(fmt.Sprintf(format, nested)))
			}
		}
	}
	account := &Account{Platform: PlatformQwen, Type: AccountTypeAPIKey}
	raw := []byte(`{"model":"qwen4-max","reasoning":{"effort":"medium"},"tİtle":1,"İnput":[],"tools":[{"parameters":{"\u0061":1}}]}`)
	normalized := normalizeQwenRequestEffort(account, raw, "", "reasoning_effort")
	require.Equal(t, "high", gjson.GetBytes(normalized, "reasoning_effort").Str)
	checkR15Parity(t, normalized)
	require.Equal(t, normalized, filterDeepSeekRequest(normalized, account))
}

func TestJSONMetaR15Bytes(t *testing.T) {
	for i := 0; i < 256; i++ {
		value := strings.Repeat("x", 63) + string([]byte{byte(i)}) + `n"`
		require.Equal(t, r15BaseQuoteEnd([]byte(value), 0), jsonMetaQuoteEnd([]byte(value), 0))
		body := []byte(`{"` + value + `:0,"input":[1]}`)
		checkR15Parity(t, body)
		var got, want string
		valid := walkJSONMeta(body, func(m jsonMetaMember) {
			if m.index == 0 {
				got = m.key
				require.Equal(t, bytes.IndexByte(body[m.start:m.value], '\\') >= 0, m.escapedKey)
			}
		})
		base := r15BaseWalk(body, func(m jsonMetaMember) {
			if m.index == 0 {
				want = m.key
			}
		})
		require.Equal(t, base, valid)
		require.Equal(t, want, got)
		if i == 0xff {
			require.True(t, valid)
			input := jsonMetaField(body, "input")
			require.Equal(t, "[1]", string(input))
			require.Same(t, &body[bytes.IndexByte(body, '[')], &input[0])
		}
	}
}

func TestJSONMetaR15LiveBody(t *testing.T) {
	const pad = 64
	prefix := `{"messages":[{"role":"user","content":"` + strings.Repeat("x", 2048) + `"}`
	body := []byte(prefix + strings.Repeat(" ", pad) + `],"prompt_cache_key":"first","prompt_cache_key":"later"}`)
	env, ok := ParseOpenAIRequestEnvelope(body)
	require.True(t, ok && env.MessagesPlainTextOnly)
	ctx := WithOpenAIRequestEnvelope(t.Context(), env)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", nil)
	account := &Account{ID: 1, Platform: PlatformDeepseek}
	cache := new(testDeepseekFileCache)
	require.NoError(t, cache.SaveDeepseekFile(ctx, 2, DeepseekFile{ID: "foreign", AccountID: 1, Origin: "https://files.example"}))
	svc := &OpenAIGatewayService{cache: cache}
	require.True(t, plainMessagesWithoutFiles(ctx, body))
	require.Same(t, req, withDeepseekWireFiles(req, account, APIProtocolChatCompletions, body))
	require.Equal(t, "first", openCodeSessionIDFromPayload(body))
	const extra = `,{"content":[{"type":"file","file_id":"foreign"}]}`
	require.Equal(t, len(extra), copy(body[len(prefix):len(prefix)+pad], extra))
	copy(body[bytes.Index(body, []byte("first")):], "fresh")
	require.True(t, env.MatchesBody(body))
	require.Equal(t, "fresh", openCodeSessionIDFromPayload(body))
	require.False(t, plainMessagesWithoutFiles(ctx, body))
	_, _, err := svc.PrepareDeepseekFileIngress(ctx, PlatformDeepseek, APIProtocolChatCompletions, 1, body)
	require.ErrorContains(t, err, "Referenced file not found")
	wire := withDeepseekWireFiles(req, account, APIProtocolChatCompletions, body)
	ref, ok := wire.Context().Value(deepseekReferencesKey{}).(deepseekReferences)
	require.True(t, ok)
	require.Equal(t, []string{"foreign"}, ref.ids)
	checkR15Parity(t, body)

	// Move the first prompt key into the former messages span without
	// changing the backing array, length or the previous prompt value.
	copy(body[len(prefix):], fmt.Sprintf("%-*s", pad+1, `],"prompt_cache_key":"early"`))
	require.True(t, env.MatchesBody(body))
	require.Equal(t, "early", openCodeSessionIDFromPayload(body))
	require.True(t, plainMessagesWithoutFiles(ctx, body))

	metadata := []byte(`{"metadata":{},"metadata":{"user_id":"first","user_id":"last"},"metadata":{"user_id":"other"}}`)
	require.Equal(t, "first", openCodeSessionIDFromPayload(metadata))
	require.Equal(t, `"first"`, string(jsonMetaField(metadata, "metadata.user_id")))
}

func TestJSONMetaR15BufferedMeter(t *testing.T) {
	attempt := new(regionalMeterAttempt)
	session := new(regionalMeterSession)
	session.current.Store(attempt)
	ctx := context.WithValue(t.Context(), regionalMeterSessionKey{}, session)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
	resp, err := (distillBenchUpstream{}).Do(c.Request, "", 0, 0)
	require.NoError(t, err)
	defer resp.Body.Close()
	result, err := new(OpenAIGatewayService).handleChatBufferedStreamingResponse(resp, c, structuredInputRetryTestAccount(), "gpt-5.4", "gpt-5.4", "gpt-5.4", time.Now())
	require.NoError(t, err)
	usage := attempt.finalUsage.Load()
	require.NotNil(t, usage)
	require.Equal(t, result.Usage.InputTokens, usage.InputTokens)
	require.Equal(t, 2, usage.OutputTokens)
}

func TestJSONMetaR15EscapedKeyAllocs(t *testing.T) {
	for _, key := range []string{`custom\nkey`, strings.Repeat("x", 4094) + `\n`} {
		for _, tc := range []struct{ name, format string }{
			{"root", `{"%s":1}`},
			{"messages", `{"messages":[{"role":"user","content":"hello","%s":1}]}`},
			{"input", `{"input":[{"type":"additional_tools","%s":1}]}`},
			{"tools", `{"tools":[{"type":"function","%s":1}]}`},
		} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, len(key)), func(t *testing.T) {
				body := []byte(fmt.Sprintf(tc.format, key))
				checkR15Parity(t, body)
				require.Zero(t, testing.AllocsPerRun(100, func() {
					scanDeepSeekObjectFast(body, false, false)
				}))
			})
		}
	}
}

func TestJSONMetaR15ReadAllocs(t *testing.T) {
	for _, n := range []int{1370000, 24 * (1 << 20) / 10} {
		body := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("a", n) + ` deepseek_ \u0061"}],"temperature":null,"prompt_cache_key":"synthetic"}`)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok && env.MessagesPlainTextOnly)
		for name, run := range r15ReadPaths(t, body, env) {
			require.Zero(t, testing.AllocsPerRun(10, run), "%s size %d", name, n)
		}
	}
}

// Frozen reference from 35e529d42. Keep the original multi-pass walks here.
func r15BaseScan(body []byte, deepseek, catalogsOnly bool) (skip, hasResponse bool) {
	start := skipOpenAIWSJSONSpace(body, 0)
	if start == len(body) || body[start] != '{' {
		return false, false
	}
	skip = true
	ok := r15BaseWalk(body, func(m jsonMetaMember) {
		if !skip {
			return
		}
		switch {
		case bytes.IndexByte(body[m.start:m.value], '\\') >= 0:
			skip = false
		case !catalogsOnly && strings.EqualFold(m.key, "response"):
			hasResponse = hasResponse || len(m.raw) > 0 && m.raw[0] == '{'
		case !catalogsOnly && (strings.EqualFold(m.key, "title") || strings.EqualFold(m.key, "safety_check")):
			skip = deepseek && len(m.raw) > 0 && m.raw[0] == '{'
		case deepseek || len(m.raw) == 0 || m.raw[0] != '[':
			return
		case strings.EqualFold(m.key, "tools"):
			skip = !r15BaseTools(m.raw, 0)
		case strings.EqualFold(m.key, "messages"):
			skip = !r15BaseItems(m.raw, true)
		case strings.EqualFold(m.key, "input"):
			skip = !r15BaseItems(m.raw, false)
		}
	})
	if !ok || !skip {
		return false, false
	}
	return true, hasResponse
}

func r15BaseItems(raw []byte, messages bool) bool {
	if !mayContainDeepSeekTool(openAIWSPayloadStringView(raw)) {
		return false
	}
	possible := false
	ok := r15BaseWalk(raw, func(item jsonMetaMember) {
		if possible || item.raw[0] != '{' {
			return
		}
		var eligible, tools bool
		valid := r15BaseWalk(item.raw, func(m jsonMetaMember) {
			switch {
			case bytes.IndexByte(item.raw[m.start:m.value], '\\') >= 0:
				possible = true
			case messages && strings.EqualFold(m.key, "role"):
				eligible = eligible || bytes.IndexByte(m.raw, '\\') >= 0 || string(m.raw) == `"system"`
			case !messages && strings.EqualFold(m.key, "type"):
				eligible = eligible || bytes.IndexByte(m.raw, '\\') >= 0 ||
					string(m.raw) == `"additional_tools"` || string(m.raw) == `"tool_search_output"`
			case strings.EqualFold(m.key, "tools") && m.raw[0] == '[':
				tools = tools || r15BaseTools(m.raw, 0)
			}
		})
		possible = possible || !valid || eligible && tools
	})
	return !ok || possible
}

func r15BaseTools(raw []byte, depth int) bool {
	if !mayContainDeepSeekTool(openAIWSPayloadStringView(raw)) {
		return false
	}
	if depth >= maxDeepSeekNamespaceDepth {
		return true
	}
	possible := false
	ok := r15BaseWalk(raw, func(tool jsonMetaMember) {
		if possible || tool.raw[0] != '{' {
			return
		}
		var namespace, children bool
		valid := r15BaseWalk(tool.raw, func(m jsonMetaMember) {
			switch {
			case bytes.IndexByte(tool.raw[m.start:m.value], '\\') >= 0:
				possible = true
			case strings.EqualFold(m.key, "type"):
				possible = possible || bytes.IndexByte(m.raw, '\\') >= 0 || apicompat.IsDeepSeekWebTool(parseRawJSONView(m.raw).Str)
				namespace = namespace || string(m.raw) == `"namespace"`
			case m.raw[0] == '[' && (strings.EqualFold(m.key, "tools") || strings.EqualFold(m.key, "children")):
				children = children || r15BaseTools(m.raw, depth+1)
			}
		})
		possible = possible || !valid || namespace && children
	})
	return !ok || possible
}

func r15BaseQuoteEnd(b []byte, pos int) int {
	for pos < len(b) {
		hit := bytes.IndexByte(b[pos:], '"')
		if hit < 0 {
			break
		}
		quote := pos + hit
		// Limit each escape search to the next quote, even for long strings
		// containing many escaped quotes or backslashes.
		for pos < quote {
			gap := bytes.IndexByte(b[pos:quote], '\\')
			if gap < 0 {
				return quote + 1
			}
			pos += gap + 1
			switch b[pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				pos++
			case 'u':
				if quote-pos < 5 {
					return -1
				}
				if _, ok := parseJSONHex4(b[pos+1 : pos+5]); !ok {
					return -1
				}
				pos += 5
			default:
				return -1
			}
		}
		if pos == quote {
			return quote + 1
		}
	}
	return -1
}

// Check structure and string escapes without decoding string values.
// Keys must decode unambiguously before a negative is trusted.
func r15BaseWalk(b []byte, visit func(jsonMetaMember)) bool {
	i := skipOpenAIWSJSONSpace(b, 0)
	if i == len(b) || (b[i] != '{' && b[i] != '[') {
		return false
	}
	end := r15BaseEnd(b, i, 0, visit, nil)
	return end > 0 && skipOpenAIWSJSONSpace(b, end) == len(b)
}

// A recursive key probe sees every occurrence, including keys inside duplicate
// histories. The member visitor only receives immediate children.
func r15BaseEnd(b []byte, pos, depth int, visit func(jsonMetaMember), probe func(string)) int {
	if pos >= len(b) {
		return -1
	}
	switch b[pos] {
	case '"':
		return r15BaseQuoteEnd(b, pos+1)
	case '{', '[':
	default:
		end := pos
		for end < len(b) && !isCanonicalJSONDelimiter(b[end]) {
			end++
		}
		if end == pos || !strings.ContainsRune("-0123456789tfn", rune(b[pos])) || !gjson.ValidBytes(b[pos:end]) {
			return -1
		}
		return end
	}
	if depth >= 10000 {
		return -1
	}
	closeByte := byte(']')
	if b[pos] == '{' {
		closeByte = '}'
	}
	pos = skipOpenAIWSJSONSpace(b, pos+1)
	if pos < len(b) && b[pos] == closeByte {
		return pos + 1
	}
	for idx := 0; pos < len(b); idx++ {
		m := jsonMetaMember{start: pos, index: idx}
		if closeByte == '}' {
			if b[pos] != '"' {
				return -1
			}
			end := r15BaseQuoteEnd(b, pos+1)
			if end < 0 {
				return -1
			}
			key := b[pos:end]
			if !gjson.ValidBytes(key) {
				return -1
			}
			if visit != nil || probe != nil {
				m.key = parseRawJSONView(key).Str
				if probe != nil {
					probe(m.key)
				}
			}
			pos = skipOpenAIWSJSONSpace(b, end)
			if pos == len(b) || b[pos] != ':' {
				return -1
			}
			pos = skipOpenAIWSJSONSpace(b, pos+1)
		}
		end := r15BaseEnd(b, pos, depth+1, nil, probe)
		if end < 0 {
			return -1
		}
		if visit != nil {
			m.value, m.raw = pos, b[pos:end]
			visit(m)
		}
		pos = skipOpenAIWSJSONSpace(b, end)
		if pos == len(b) {
			return -1
		}
		if b[pos] == closeByte {
			return pos + 1
		}
		if b[pos] != ',' {
			return -1
		}
		pos = skipOpenAIWSJSONSpace(b, pos+1)
	}
	return -1
}
