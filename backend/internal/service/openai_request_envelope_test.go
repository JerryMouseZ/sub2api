package service

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func TestOpenAIRequestEnvelopeAllocations(t *testing.T) {
	body := []byte(`{"model":"gpt-5","messages":[{"role":"user","content":"` + strings.Repeat("x", 1370000) + `"}],"stream":true,"reasoning_effort":"high","prompt_cache_key":"cache"}`)
	var env *OpenAIRequestEnvelope
	parse := func() { env, _ = ParseOpenAIRequestEnvelope(body) }
	allocs := testing.AllocsPerRun(50, parse)
	result := testing.Benchmark(func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			parse()
		}
	})
	if !env.MessagesPlainTextOnly || env.ExplicitRequestedEffort != "high" {
		t.Fatal("missing plain text or effort")
	}
	ctx := WithOpenAIRequestEnvelope(t.Context(), env)
	cached := testing.AllocsPerRun(100, func() {
		if ExplicitRequestedReasoningEffortFromContext(ctx, body) != "high" {
			t.Fatal("cache miss")
		}
	})
	t.Logf("parse %.0f allocs/op, %d B/op, cached effort %.0f allocs/op", allocs, result.AllocedBytesPerOp(), cached)
	if allocs > 6 || result.AllocedBytesPerOp() >= 1024 || cached != 0 {
		t.Fatal("allocation budget exceeded")
	}
}

func TestOpenAIRequestEnvelopeClonesLongScalars(t *testing.T) {
	want := strings.Repeat("x", 257)
	body := []byte(`{"model":"` + want + `","prompt_cache_key":"` + want +
		`","metadata":{"user_id":"` + want + `"},"client_metadata":{"session_id":"` + want + `"}}`)
	env, ok := ParseOpenAIRequestEnvelope(body)
	if !ok {
		t.Fatal("invalid test request")
	}
	model, key, user, session := env.Model, env.PromptCacheKey, env.MetadataUserID, env.ClientMetadataSessionID
	clear(body)
	if model != want || key != want || user != want || session != want {
		t.Fatal("persisted scalar changed when the request buffer was cleared")
	}
}

func TestOpenAIRequestEnvelopeFields(t *testing.T) {
	for _, raw := range []string{"true", "false", `"true"`, "null", "1"} {
		e, ok := ParseOpenAIRequestEnvelope([]byte(`{"stream":` + raw + `}`))
		if !ok || e.Stream != (raw == "true") || e.StreamValid != (raw == "true" || raw == "false") {
			t.Fatal(raw)
		}
	}
	for _, key := range []string{"model", `mo\u0064el`} {
		b := []byte(`  {"` + key + `":" first ","model":"second","reasoning_effort":"high","reasoning_effort":"low","messages":[{"content":"a\"b"}],"tools":[],"metadata":{"user_id":"u"},"client_metadata":{"session_id":"s"}}`)
		e, ok := ParseOpenAIRequestEnvelope(b)
		if !ok || !e.ModelValid || e.TrimmedModel != "first" || e.Stream || !e.StreamValid || e.ExplicitRequestedEffort != "high" || !e.MessagesPlainTextOnly || e.MetadataUserID != "u" || e.ClientMetadataSessionID != "s" {
			t.Fatalf("%+v", e)
		}
		for span, want := range map[[2]int]string{e.MessagesSpan: `[{"content":"a\"b"}]`, e.ToolsSpan: "[]", e.MetadataSpan: `{"user_id":"u"}`, e.ClientMetadataSpan: `{"session_id":"s"}`} {
			if string(b[span[0]:span[1]]) != want {
				t.Fatal(span, want)
			}
		}
	}
	if _, ok := ParseOpenAIRequestEnvelope([]byte("{")); ok {
		t.Fatal("invalid JSON")
	}
}

func TestOpenAIRequestEnvelopePolicy(t *testing.T) {
	body := []byte(`{"model":"gpt-5","reasoning_\u0065ffort":"high","in\u0070ut":[{"type":"configuration_update","reasoning":{"effort":"xhigh"}}]}`)
	e, ok := ParseOpenAIRequestEnvelope(body)
	if !ok || e.FlatReasoningEffort != "high" || e.ExplicitRequestedEffort != "xhigh" {
		t.Fatalf("%+v", e)
	}
	ctx := WithOpenAIRequestEnvelope(t.Context(), e)
	if _, _, err := ApplyOpenAIReasoningEffortPolicyWithContext(ctx, body, "low", nil, ReasoningEffortOverLimitDeny, e.Model); err == nil {
		t.Fatal("escaped policy bypass")
	}
	changed, err := sjson.SetBytes(body, "model", "gpt-6")
	if err != nil || e.MatchesBody(changed) || e.MatchesBody(body[:len(body)-1]) || OpenAIRequestEnvelopeFor(ctx, bytes.Clone(body)) != nil || OpenAIRequestEnvelopeFor(t.Context(), body) != nil {
		t.Fatal("body identity mismatch", err)
	}
}
func TestOpenAIRequestEnvelopeMedia(t *testing.T) {
	for _, msg := range []string{`{"content":[]}`, `{"content":"x","audio":null}`, `{"image_url":"x","content":null}`, `{"content":"text","content":[{}]}`} {
		if ParseOpenAIRequestEnvelopeValidated([]byte(`{"messages":[` + msg + `]}`)).MessagesPlainTextOnly {
			t.Fatal(msg)
		}
	}
}

func TestOpenAIRequestEnvelopeFastValidation(t *testing.T) {
	check := func(s string) {
		b := []byte(s)
		if got, want := fastValidJSONBytes(b), gjson.ValidBytes(b); got != want {
			t.Errorf("%q: got %v, want %v", s, got, want)
		}
	}
	for _, s := range []string{"", " \t\r\n", "{} []", "nullx", "tru", "true false", "[1,]", "[,1]", "[1 2]", `{"a":0,}`, `{"a" 1}`, `{1:2}`, `{"a":[}`,
		"0", "-0", "01", "-01", "+1", "1.", "-.3", "1e", "1e+", "1E-3", "-12.45e+6", "NaN", "Infinity", `"\q"`, `"\u123x"`, `"\u123"`, "\x0btrue"} {
		check(s)
	}
	sample := []byte(` {"键":[true,false,null,{},[],-0.25E+2,"abcdefghijk\"\\\/\b\f\n\r\t\u00Af😀"]}`)
	for i := 0; i <= len(sample); i++ {
		check(string(sample[:i]))
	}
	for i := 0; i < 16; i++ {
		for _, v := range []string{"\x00", "\x1f", "\x7f", "\xff", "\xc0\x80", "\xed\xa0\x80", "\xf0\x90", "é", "😀", `\u0041`, `\"`, `"`} {
			check(`"` + strings.Repeat("x", i) + v + `abcdefgh"`)
		}
	}
	deep := strings.Repeat("[", 10000) + strings.Repeat("]", 10000)
	check(deep)
	if !fastValidJSONBytes([]byte(deep)) || fastValidJSONBytes([]byte("["+deep+"]")) {
		t.Fatal("incorrect nesting limit")
	}
	if n := testing.AllocsPerRun(100, func() { fastValidJSONBytes(sample) }); n != 0 {
		t.Fatalf("validator allocations: %v", n)
	}
}

func TestOpenAIRequestEnvelopeMessageDuplicates(t *testing.T) {
	for raw, want := range map[string]bool{`{"messages":[{"content":null}],"messages":[{}]}`: true, `{"mess\u0061ges":[{}],"messages":[]}`: false, `{"messages":[],"input":null}`: false} {
		body := []byte(raw)
		e, ok := ParseOpenAIRequestEnvelope(body)
		if !ok || e.MessagesPlainTextOnly != want || ParseOpenAIRequestEnvelopeValidated(body).MessagesPlainTextOnly != want {
			t.Fatal(raw)
		}
	}
}
