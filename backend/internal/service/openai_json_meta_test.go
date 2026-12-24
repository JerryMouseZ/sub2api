package service

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpenAIJSONMetaToolsAdmission(t *testing.T) {
	const image = `[{"type":"image_generation"}]`
	const mixed = `[{"type":"deepseek_read_url"},{"type":"image_generation"}]`
	const ordinary = `[{"type":"function","name":"local"}]`
	for _, tc := range []struct{ fields, want string }{
		{`"Tools":` + image, `"Tools":` + image},
		{`"Tools":` + ordinary, `"Tools":` + ordinary},
		{`"Tools":` + mixed, `"Tools":` + image},
		{`"tools":` + ordinary + `,"TOOLS":[]`, `"tools":` + ordinary + `,"TOOLS":[]`},
	} {
		body := []byte(`{` + tc.fields + `}`)
		original := bytes.Clone(body)
		out := filterDeepSeekRequestObject(body, nil, false)
		require.Equal(t, `{`+tc.want+`}`, string(out), tc.fields)
		require.Equal(t, original, body)
		if tc.fields == tc.want {
			require.Same(t, &body[0], &out[0])
		}
		if !explicitImageGenerationDeclarationsFromRoot(parseRawJSONView(body)) {
			require.False(t, explicitImageGenerationDeclarationsFromRoot(parseRawJSONView(out)), tc.fields)
		}
		for _, prefix := range []string{
			`{"messages":[{"role":"system",`,
			`{"input":[{"type":"additional_tools",`,
			`{"tools":[{"type":"namespace",`,
			`{"tools":[{"type":"namespace","children":[` + strings.Repeat(`{"type":"namespace","tools":[`, 33) + `{"type":"namespace",`,
		} {
			suffix := strings.Repeat(`}] `, strings.Count(prefix, "[")) + `}`
			raw := []byte(prefix + tc.fields + suffix)
			require.JSONEq(t, prefix+tc.want+suffix, string(filterDeepSeekRequest(raw, nil)), tc.fields)
		}
	}
	body := []byte(`{"title":{},"Tools":` + image + `}`)
	require.Equal(t, `{"Tools":`+image+`}`, string(filterDeepSeekRequest(body, nil)))
}

func TestOpenAIJSONMetaDuplicateToolsAdmission(t *testing.T) {
	body := []byte(`{"tools":[{"type":"deepseek_web_search"}],"tools":[{"type":"image_generation"}]}`)
	out := filterDeepSeekRequest(body, nil)
	require.Equal(t, `{"tools":[],"tools":[{"type":"image_generation"}]}`, string(out))
	require.False(t, explicitImageGenerationDeclarationsFromRoot(parseRawJSONView(out)))
}

func TestOpenAIJSONMetaDeepNamespace(t *testing.T) {
	const ordinary = `{"type":"function","name":"lookup","description":"<lookup>","parameters":{"maximum":9007199254740993}}`
	const depth = 40
	prefix := `{"tools":[` + strings.Repeat(`{"type":"namespace","children":[`, depth)
	suffix := strings.Repeat(`]}`, depth) + `]}`
	body := []byte(prefix + `{"type":"deepseek_web_search"},` + ordinary + suffix)
	require.True(t, hasDeepSeekCatalog(body))
	require.Equal(t, deepSeekCatalogKinds{provider: true, other: true}, deepSeekToolKinds(parseRawJSONView(body).Get("tools")))
	out := filterDeepSeekRequest(body, nil)
	require.JSONEq(t, prefix+ordinary+suffix, string(out))
	require.Contains(t, string(out), "9007199254740993")
	require.False(t, hasDeepSeekCatalog(out))
}

func TestOpenAIJSONMetaWebSocketToolInheritance(t *testing.T) {
	body := []byte(`{"Tools":[]}`)
	inherited := deepSeekCatalogKinds{provider: true}
	require.ErrorIs(t, checkDeepSeekCatalog(body, inherited, false, true, false), errDeepSeekFrozenCatalog)
	require.NoError(t, checkDeepSeekCatalog([]byte(`{"tools":[]}`), inherited, false, true, false))
	require.Equal(t, body, filterDeepSeekRequestObject(body, nil, false))
}

func TestOpenAIJSONMetaObservationEffort(t *testing.T) {
	for _, tc := range []struct{ first, want string }{
		{`{}`, "high"},
		{`{"effort":null}`, "medium"},
		{`{"effort":"low"}`, "low"},
	} {
		body := []byte(`{"model":"gpt-5","reasoning":` + tc.first + `,"reasoning":{"effort":"high"},"reasoning_effort":"medium"}`)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok)
		require.Equal(t, tc.want, env.ExplicitRequestedEffort)
		require.Equal(t, tc.want, explicitRequestedReasoningEffortFromBody(body))
		for _, cached := range []bool{false, true} {
			ctx := t.Context()
			if cached {
				ctx = WithOpenAIRequestEnvelope(ctx, env)
			}
			require.Equal(t, tc.want, effectiveRequestEffort(ctx, body))
			require.Equal(t, tc.want, ExplicitRequestedReasoningEffortFromContext(ctx, body))
			effort, ok := observationEffort(WithObservationRequestEffort(ctx, body))
			require.True(t, ok)
			require.Equal(t, tc.want, effort)
			chat, _ := observedChatRequestContext(ctx, nil, body)
			effort, ok = observationEffort(chat)
			require.True(t, ok)
			require.Equal(t, tc.want, effort)
		}
	}
}

func TestOpenAIJSONMetaEffectiveEffort(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{`{"reasoning":{},"reasoning":{"effort":"high"},"reasoning_effort":"medium"}`, "high"},
		{`{"reasoning_effort":"low","reasoning_effort":"high"}`, "low"},
		{`{"reasoning":{},"reas\u006fning":{"effort":"high"},"reasoning_\u0065ffort":"low","reasoning_effort":"medium"}`, "high"},
		{`{"reasoning":{},"reasoning":{"experimental":{"persistent":{}}},"reasoning_effort":"medium"}`, "persistent"},
		{`{"reasoning":{"experimental":{"persistent":null}},"reasoning":{"experimental":{"persistent":{}}},"reasoning_effort":"medium"}`, "medium"},
		{`{"reasoning_\u0065ffort":"disabled","reasoning_effort":"medium"}`, "persistent"},
	} {
		body := []byte(tc.raw)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok)
		require.Equal(t, tc.want, effectiveRequestEffort(t.Context(), body), tc.raw)
		ctx := WithOpenAIRequestEnvelope(t.Context(), env)
		require.Equal(t, tc.want, effectiveRequestEffort(ctx, body), tc.raw)
		chat, _ := observedChatRequestContext(t.Context(), nil, body)
		require.Equal(t, tc.want, effectiveRequestEffort(chat, body), tc.raw)
	}
}

func TestOpenAIJSONMetaDuplicateEffortPolicy(t *testing.T) {
	for _, raw := range []string{
		`{"model":"gpt-test-ultra","reasoning":{},"reasoning":{"effort":"high"}}`,
		`{"model":"gpt-test-ultra","reas\u006fning":{},"reasoning":{"effort":" high "},"reasoning_effort":"low"}`,
		`{"model":"gpt-test-ultra","output_config":{},"output_config":{"effort":"high"}}`,
	} {
		body := []byte(raw)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok)
		for _, cached := range []bool{false, true} {
			ctx := t.Context()
			if cached {
				ctx = WithOpenAIRequestEnvelope(ctx, env)
			}
			out, changed, err := ApplyOpenAIReasoningEffortPolicyWithContext(ctx, body, "medium", nil, ReasoningEffortOverLimitDeny, "")
			require.ErrorAs(t, err, new(*ReasoningEffortPolicyAmbiguousError), "cached=%v body=%s", cached, raw)
			require.False(t, changed)
			require.Equal(t, body, out)
		}
		if env.HasReasoning {
			require.Equal(t, "high", env.ReasoningEffortField)
		}
	}
}

func TestOpenAIJSONMetaRejectsAmbiguousEffortFields(t *testing.T) {
	for _, raw := range []string{
		"{\"model\":\"gpt-5\",\"input\":[{\"type\":\"configuration_update\",\"reasoning\":{\"effort\":\"low\"}}],\"input\":[{\"type\":\"configuration_update\",\"reasoning\":{\"effort\":\"high\"}}]}",
		"{\"model\":\"gpt-5\",\"reasoning\":{},\"reasoning\":{\"effort\":\"high\"},\"input\":\"ok\"}",
		"{\"model\":\"gpt-5\",\"reasoning\":{\"effort\":\"low\",\"effort\":\"high\"}}",
		"{\"model\":\"gpt-5\",\"reasoning_effort\":\"low\",\"reasoning_effort\":\"high\"}",
		"{\"model\":\"gpt-5\",\"output_config\":{\"effort\":\"low\",\"effort\":\"high\"}}",
		"{\"model\":\"gpt-5\",\"input\":[{\"type\":\"configuration_update\",\"reasoning\":{\"effort\":\"low\",\"effort\":\"high\"}}]}",
		"{\"model\":\"gpt-5\",\"input\":[{\"type\":\"configuration_update\",\"reasoning\":{},\"reasoning\":{\"effort\":\"high\"}}]}",
	} {
		body := []byte(raw)
		env, ok := ParseOpenAIRequestEnvelope(body)
		require.True(t, ok, raw)
		require.True(t, env.reasoningPolicyAmbiguous, raw)
		ctx := WithOpenAIRequestEnvelope(t.Context(), env)
		out, changed, err := ApplyOpenAIReasoningEffortPolicyWithContext(ctx, body, "medium", nil, ReasoningEffortOverLimitDowngrade, "")
		require.ErrorAs(t, err, new(*ReasoningEffortPolicyAmbiguousError), raw)
		require.True(t, IsReasoningEffortPolicyDenied(err), raw)
		require.False(t, changed, raw)
		require.Equal(t, body, out, raw)
	}

	body := []byte("{\"model\":\"gpt-5\",\"reasoning\":{},\"reasoning\":{\"effort\":\"high\"}}")
	_, _, err := ApplyOpenAIReasoningEffortPolicyWithContext(t.Context(), body, "", nil, ReasoningEffortOverLimitDowngrade, "")
	require.NoError(t, err)

	body = []byte(`{"model":"gpt-5","input":[{"type":"message","reasoning":{"effort":"low","effort":"high"}}]}`)
	env, ok := ParseOpenAIRequestEnvelope(body)
	require.True(t, ok)
	require.False(t, env.reasoningPolicyAmbiguous, "duplicate effort in a non-configuration input item is unrelated to the policy")
	ctx := WithOpenAIRequestEnvelope(t.Context(), env)
	_, _, err = ApplyOpenAIReasoningEffortPolicyWithContext(ctx, body, "medium", nil, ReasoningEffortOverLimitDowngrade, "")
	require.NoError(t, err)
}

func TestChatRequestContextModelUsesParsedEnvelope(t *testing.T) {
	body := []byte("{\"model\":\"gpt-5.4\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}")
	ctx, model := chatRequestContext(t.Context(), nil, body)
	require.Equal(t, "gpt-5.4", model)
	require.NotNil(t, OpenAIRequestEnvelopeFor(ctx, body))

	duplicate := []byte("{\"model\":\"gpt-5.4\",\"model\":\"o3\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}")
	env, valid := ParseOpenAIRequestEnvelope(duplicate)
	require.True(t, valid)
	require.True(t, env.gatewayModelNeedsFallback)
	_, model = chatRequestContext(WithOpenAIRequestEnvelope(t.Context(), env), nil, duplicate)
	require.Equal(t, "gpt-5.4", model, "observation keeps the envelope's first-match model")
	require.Equal(t, "o3", gatewayProtocolBodyModel(duplicate), "gateway selection retains its decoder semantics")

	escapedDuplicate := []byte("{\"model\":\"gpt-5.4\",\"mo\\u0064el\":\"o3\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}")
	env, valid = ParseOpenAIRequestEnvelope(escapedDuplicate)
	require.True(t, valid)
	require.True(t, env.gatewayModelNeedsFallback)
	_, model = chatRequestContext(WithOpenAIRequestEnvelope(t.Context(), env), nil, escapedDuplicate)
	require.Equal(t, "gpt-5.4", model)
	require.Equal(t, "o3", gatewayProtocolBodyModel(escapedDuplicate))

	caseVariant := bytes.Replace(duplicate, []byte("model"), []byte("MODEL"), 1)
	env, valid = ParseOpenAIRequestEnvelope(caseVariant)
	require.True(t, valid)
	require.True(t, env.gatewayModelNeedsFallback)
	require.Equal(t, "o3", gatewayProtocolBodyModel(caseVariant))

	invalidUTF8 := bytes.Replace(body, []byte("gpt-5.4"), []byte{'g', 'p', 't', '-', 0xff}, 1)
	env, valid = ParseOpenAIRequestEnvelope(invalidUTF8)
	require.True(t, valid)
	require.True(t, env.gatewayModelNeedsFallback)
	require.Equal(t, "gpt-\ufffd", gatewayProtocolBodyModel(invalidUTF8))

	unpairedSurrogate := bytes.Replace(body, []byte("gpt-5.4"), []byte("gpt-\\ud800\\u0041"), 1)
	env, valid = ParseOpenAIRequestEnvelope(unpairedSurrogate)
	require.True(t, valid)
	require.True(t, env.gatewayModelNeedsFallback)
	require.Equal(t, "gpt-\ufffdA", gatewayProtocolBodyModel(unpairedSurrogate))
}

func TestOpenAIJSONMetaDuplicateToolsKeepPositions(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{`{"tools":[],"tools":[{"type":"deepseek_read_url"},{"type":"image_generation"}]}`,
			`{"tools":[],"tools":[{"type":"image_generation"}]}`},
		{`  {"tools":[{"type":"deepseek_read_url"}],"messages":[{"role":"system","tools":[{"type":"deepseek_read_url"}]}],"to\u006fls":[{"type":"function"},{"type":"deepseek_web_search"}],"TOOLS":[{"type":"deepseek_read_url"}]}`,
			`  {"tools":[],"messages":[],"to\u006fls":[{"type":"function"}],"TOOLS":[]}`},
	} {
		body := []byte(tc.raw)
		out := filterDeepSeekRequest(body, nil)
		require.Equal(t, tc.want, string(out))
		require.Equal(t, tc.raw, string(body))
		require.False(t, explicitImageGenerationDeclarationsFromRoot(parseRawJSONView(out)))
		require.False(t, hasDeepSeekCatalog(out))
	}
}

func TestOpenAIJSONMetaOrderedDeepTools(t *testing.T) {
	const keep = `{"TYPE":"deepseek_web_search","Type":"function","name":"keep","name":"second"}`
	const remove = `{"Type":"function","TYPE":"deepseek_read_url"}`
	prefix := `{"tools":[` + strings.Repeat(`{"type":"namespace","tools":[`, 40)
	suffix := strings.Repeat(`]}`, 40) + `]}`
	body := []byte(prefix + `{"TOOLS":[` + remove + `],"type":"namespace","Children":[` + keep + `],"children":[` + remove + `],"TOOLS":[` + keep + `]}` + suffix)
	want := prefix + `{"TOOLS":[],"type":"namespace","Children":[` + keep + `],"children":[],"TOOLS":[` + keep + `]}` + suffix
	require.Equal(t, want, string(filterDeepSeekRequest(body, nil)))
}

func TestOpenAIJSONMetaStringEscapes(t *testing.T) {
	for _, raw := range []string{`{"x":"\q"}`, `{"x":"\u12"}`, `{"x":"\u01gx"}`, `{"x":["\\\q"]}`, `{"x":"abc\`} {
		require.False(t, walkJSONMeta([]byte(raw), nil), raw)
		skip, _ := scanDeepSeekObjectFast([]byte(raw), false, false)
		require.False(t, skip, raw)
	}
	for _, raw := range []string{`{"x":"\"\\\/\b\f\n\r\t\u012A"}`, `{"x":["\\q","\\u02zz","\\\"end"]}`} {
		require.True(t, walkJSONMeta([]byte(raw), nil), raw)
	}
}
