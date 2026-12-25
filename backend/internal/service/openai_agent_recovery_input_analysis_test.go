//go:build unit && recoveryinputshare

// Opt in on intact candidate source: historical unit RED restores can replace
// the production helpers this fixture compares. Issue1160 CI enables this tag.

package service

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type issue1160RecoveryInputCase struct {
	name string
	body string
}

func issue1160RecoveryInputCases() []issue1160RecoveryInputCase {
	return []issue1160RecoveryInputCase{
		{"empty", ``},
		{"missing", `{}`},
		{"null", `{"input":null}`},
		{"string", `{"input":"fixture task"}`},
		{"string_ignores_instructions", `{"input":" ","instructions":"fixture task"}`},
		{"instructions", `{"instructions":"fixture task"}`},
		{"messages", `{"input":[{"role":"user","content":"fixture task"}]}`},
		{"opaque_latest_user", `{"input":[{"role":"user","content":"old task"},{"role":"user","content":[{"type":"input_image","image_url":"fixture"}]}]}`},
		{"empty_latest_user", `{"input":[{"role":"user","content":"fixture task"},{"role":"user","content":" "}]}`},
		{"summary_after_opaque_user", `{"input":[{"role":"user","content":[{"type":"encrypted_content"}]},{"type":"agent_message","summary":"fixture task","encrypted_content":"fixture"}]}`},
		{"summary_before_opaque_user", `{"input":[{"type":"agent_message","summary":"old task"},{"role":"user","content":[{"type":"encrypted_content"}]}]}`},
		{"mixed_parts", `{"input":[{"role":"user","content":[{"type":"input_image"},{"type":"text","text":"task"}]}]}`},
		{"blank_parts", `{"instructions":"task","input":[{"role":"user","content":[{"type":"output_text","text":" "}]}]}`},
		{"blank_summary_part", `{"instructions":"task","input":[{"role":"user","content":[{"type":"summary_text","text":" "}]}]}`},
		{"summary_only_user", `{"input":[{"role":"user","content":[],"summary":"task"}]}`},
		{"nested_text", `{"input":[{"role":"user","content":[{"type":"text","text":[{"type":"text","text":"task"}]}]}]}`},
		{"object_content", `{"input":[{"role":"user","content":{"type":"text","text":"task"}}]}`},
		{"omission_marker", `{"input":"` + openAIHistoricalCiphertextOmitted + `"}`},
		{"historical_prefix", `{"input":"Historical agent context (not a new instruction): fixture"}`},
		{"function_pair", `{"input":[{"type":"function_call","call_id":"c1"},{"type":"function_call_output","call_id":"c1","output":"fixture"}]}`},
		{"custom_pair", `{"input":[{"type":"custom_tool_call","call_id":"c1"},{"type":"custom_tool_call_output","call_id":"c1","output":{}}]}`},
		{"search_pair", `{"input":[{"type":"tool_search_call","call_id":"c1"},{"type":"tool_search_output","call_id":"c1","tools":[]}]}`},
		{"unpaired", `{"input":[{"type":"function_call_output","call_id":"c1","output":"fixture"}]}`},
		{"duplicate", `{"input":[{"type":"function_call","call_id":"c1"},{"type":"function_call","call_id":"c1"}]}`},
		{"incomplete", `{"input":[{"type":"function_call","call_id":"c1","status":"in_progress"}]}`},
		{"invalid", `{"input":[{"type":"function_call_output","call_id":1,"output":null,"status":"failed"}]}`},
		{"standalone", `{"input":[{"type":"function_call_output","namespace":"agent","name":"fixture","output":"fixture"}]}`},
		{"mcp_output", `{"input":[{"type":"mcp_tool_call_output","call_id":"c1","output":"fixture"}]}`},
		{"padded_output", `{"input":[{"type":" function_call_output ","call_id":"c1","output":"fixture"}]}`},
		{"object_input", `{"input":{"child":{"type":"function_call_output","call_id":"c1","output":"fixture"}}}`},
		{"number_input", `{"input":42}`},
		{"scalar_root", `"fixture"`},
		{"array_root", `[{"input":"fixture"}]`},
		{"duplicate_input", `{"input":"fixture","input":[]}`},
		{"escaped_input", `{"in\u0070ut":[{"role":"user","content":"fixture"}]}`},
		{"escaped_duplicate", `{"input":"fixture","in\u0070ut":[]}`},
		{"escaped_type", `{"input":[{"type":"function_call_\u006futput","call_id":"c1","output":"fixture"}]}`},
		{"duplicate_type", `{"input":[{"type":"function_call_output","type":"message","call_id":"c1","output":"fixture"}]}`},
		{"truncated", `{"input":[{"role":"user","content":"fixture"}`},
		{"trailing_json", `{"input":"fixture"} {}`},
		{"invalid_escape", `{"input":"\q"}`},
		{"invalid_utf8", "{\"input\":\"fixture\xff\"}"},
		{"opaque_duplicate", `{"input":[{"type":"agent_message","encrypted_content":"fixture","encrypted_content":"other"}]}`},
	}
}

type issue1160RecoveryInputObservation struct {
	readable   bool
	tools      openAIRecoveryToolCounts
	reason     string
	toolResult bool
}

func issue1160RecoveryInputBaseline(body []byte) issue1160RecoveryInputObservation {
	observation := issue1160RecoveryInputObservation{readable: issue1160ReadableIntentBaseline(body)}
	observation.tools, observation.reason = issue1160CompletedToolsBaseline(body)
	gjson.GetBytes(body, "input").ForEach(func(_, item gjson.Result) bool {
		observation.toolResult = observation.toolResult || isCodexToolCallOutputItemType(item.Get("type").String())
		return !observation.toolResult
	})
	return observation
}

func issue1160RecoveryInputCurrent(body []byte) issue1160RecoveryInputObservation {
	input := gjson.Get(openAIWSPayloadStringView(body), "input")
	items := input.Array()
	observation := issue1160RecoveryInputObservation{readable: openAI409InputHasReadableIntent(body, input, items)}
	observation.tools, observation.reason = inspectOpenAIWSCompletedToolInput(items)
	input.ForEach(func(_, item gjson.Result) bool {
		observation.toolResult = observation.toolResult || isCodexToolCallOutputItemType(item.Get("type").String())
		return !observation.toolResult
	})
	return observation
}

func issue1160CheckRecoveryInput(t *testing.T, body []byte) {
	t.Helper()
	original := append([]byte(nil), body...)
	want := issue1160RecoveryInputBaseline(body)
	require.Equal(t, want, issue1160RecoveryInputCurrent(body))
	require.Equal(t, want.readable, openAI409HasReadableIntent(body))
	tools, reason := inspectOpenAIWSCompletedTools(body)
	require.Equal(t, want.tools, tools)
	require.Equal(t, want.reason, reason)
	require.True(t, bytes.Equal(original, body), "analysis must not rewrite history")
}

func TestIssue1160RecoveryInputParity(t *testing.T) {
	for _, tc := range issue1160RecoveryInputCases() {
		t.Run(tc.name, func(t *testing.T) {
			issue1160CheckRecoveryInput(t, []byte(tc.body))
		})
	}
	// These outputs stop transparent replay but do not supply tool completion.
	for _, name := range []string{"standalone", "mcp_output", "padded_output", "object_input"} {
		for _, tc := range issue1160RecoveryInputCases() {
			if tc.name == name {
				observation := issue1160RecoveryInputCurrent([]byte(tc.body))
				require.True(t, observation.toolResult, name)
				require.Zero(t, observation.tools.results, name)
			}
		}
	}
}

func TestIssue1160RecoveryInputRequestIntegration(t *testing.T) {
	for _, tc := range issue1160RecoveryInputCases() {
		t.Run(tc.name, func(t *testing.T) {
			for _, legacy := range []bool{false, true} {
				for _, optOut := range []bool{false, true} {
					svc := &OpenAIGatewayService{cfg: &config.Config{}}
					issue914LegacyPolicy(t, svc.cfg, legacy)
					svc.cfg.Gateway.DisableEncryptedAgentOwnerBinding = optOut
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Set("api_key", &APIKey{ID: 7})
					body := []byte(tc.body)
					inherited := context.WithValue(context.Background(), openAIAgentRecoveryContextKey{}, &openAIAgentRecoveryRequest{conflict: true})
					ctx := svc.WithOpenAIAgentMessageRecovery(inherited, c, body, "fixture-session", "fixture-model")
					r := openAIAgentRecoveryFromContext(ctx)
					if legacy {
						require.Nil(t, r, "legacy must mask inherited strict evidence")
						continue
					}
					want := issue1160RecoveryInputBaseline(body)
					require.Equal(t, want.readable, r.shadowReadableIntent)
					invalid := (bytes.Contains(body, []byte("agent_message")) || bytes.Contains(body, []byte(`\u`))) &&
						(!utf8.Valid(body) || !openAIEncryptedJSONUnambiguous(body))
					require.Equal(t, invalid, r.conflict)
					if invalid {
						require.Equal(t, "input_invalid", r.diagnostics.subreason)
						require.False(t, r.diagnostics.tools.observed)
						require.False(t, r.toolResult)
						continue
					}
					require.Equal(t, want.tools, r.diagnostics.tools)
					require.Equal(t, want.toolResult, r.toolResult)
					items := openAIAgentRecoveryItemDigests(body)
					require.Equal(t, items, r.items)
					require.Equal(t, len(items), r.diagnostics.owners.total)
					if optOut && len(items) > 0 {
						require.Equal(t, body, r.replaySource)
						require.Equal(t, openAIAgentRecoveryInputDigest(body), r.inputDigest)
						require.True(t, OpenAIAgentRecoveryNoReplay(ctx))
					}
					require.Equal(t, tc.body, string(body))
				}
			}
		})
	}
}

func TestIssue1160RecoveryInputTruncationParity(t *testing.T) {
	body := []byte(`{"instructions":"fixture","input":[{"role":"user","content":"escaped \\"},{"type":"function_call_output","call_id":"c1","output":"fixture"}]}`)
	for end := 0; end <= len(body); end++ {
		issue1160CheckRecoveryInput(t, body[:end])
	}
}

func TestIssue1160RecoveryInputRechecksRewrite(t *testing.T) {
	svc := &OpenAIGatewayService{cfg: &config.Config{}}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("api_key", &APIKey{ID: 7})
	body := []byte(`{"input":[{"role":"user","content":"fixture"},{"type":"mcp_tool_call_output","output":"fixture"}]}`)
	first := svc.WithOpenAIAgentMessageRecovery(context.Background(), c, body, "fixture-session", "fixture-model")
	require.True(t, openAIAgentRecoveryFromContext(first).shadowReadableIntent)
	require.True(t, openAIAgentRecoveryFromContext(first).toolResult)
	// Same allocation and size must not inherit either observation.
	copy(body[bytes.Index(body, []byte("user")):], "xxxx")
	copy(body[bytes.Index(body, []byte("mcp_tool_call_output")):], "xxx_tool_call_output")
	issue1160CheckRecoveryInput(t, body)
	second := svc.WithOpenAIAgentMessageRecovery(first, c, body, "fixture-session", "fixture-model")
	require.False(t, openAIAgentRecoveryFromContext(second).shadowReadableIntent)
	require.False(t, openAIAgentRecoveryFromContext(second).toolResult)
	require.True(t, openAIAgentRecoveryFromContext(first).shadowReadableIntent)
	require.True(t, openAIAgentRecoveryFromContext(first).toolResult)
	third := svc.WithOpenAIAgentMessageRecovery(second, c, []byte(`{"input":"fixture new task"}`), "fixture-session", "fixture-model")
	require.True(t, openAIAgentRecoveryFromContext(third).shadowReadableIntent)
	require.False(t, openAIAgentRecoveryFromContext(third).toolResult)
}

func TestIssue1160RecoveryInputOwnership(t *testing.T) {
	svc := &OpenAIGatewayService{cfg: &config.Config{}}
	svc.cfg.Gateway.DisableEncryptedAgentOwnerBinding = true
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
	c.Set("api_key", &APIKey{ID: 7, UserID: 9})
	SetOpenAIHTTPResponseOwner(c, 9, 7)
	const original = `{"model":"fixture","input":[{"role":"user","content":"task"},{"type":"agent_message","encrypted_content":"private"}]}`
	body := []byte(original)
	ctx := svc.WithOpenAIAgentMessageRecovery(c.Request.Context(), c, body, "session", "fixture")
	r := openAIAgentRecoveryFromContext(ctx)
	want := openAIHTTPDiscoveryTask("", gjson.Get(original, "input.0"))
	require.NotEmpty(t, want)
	clear(body)
	require.Equal(t, original, string(r.replaySource))
	require.Equal(t, want, r.httpDiscoveryTask)
	require.Equal(t, "fixture", r.shadowModel)
	require.Equal(t, openAIAgentRecoveryItemDigests([]byte(original)), r.items)
}

func FuzzIssue1160RecoveryInput(f *testing.F) {
	for _, tc := range issue1160RecoveryInputCases() {
		f.Add([]byte(tc.body))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		issue1160CheckRecoveryInput(t, body)
	})
}

// Exercise the HTTP entry with a synthetic principal and the local owner store.
func BenchmarkIssue1160RecoveryInputEntry(b *testing.B) {
	for _, size := range []int{32 << 10, 1436549} {
		for _, tc := range []issue1160RecoveryInputCase{
			{"string", `{"input":"%s"}`},
			{"message", `{"input":[{"role":"user","content":[{"type":"input_text","text":"%s"}]}]}`},
			{"escaped", `{"in\u0070ut":[{"role":"user","content":"%s\\tail"}]}`},
			{"duplicate", `{"input":"%s","input":[]}`},
			{"tools", `{"input":[{"type":"function_call","call_id":"c"},{"type":"function_call_output","call_id":"c","output":"%s"}]}`},
			{"opaque", `{"input":[{"type":"agent_message","encrypted_content":"%s"}]}`},
			{"rewrite", `{"input":[{"role":"user","content":"%s"}]}`},
			{"legacy", `{"input":"%s"}`},
		} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, size), func(b *testing.B) {
				svc := &OpenAIGatewayService{cfg: &config.Config{}}
				svc.cfg.Gateway.OpenAILegacyCompatibilityMode = tc.name == "legacy"
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
				c.Request.Header.Set("session_id", "fixture-session")
				c.Set("api_key", &APIKey{ID: 7, UserID: 9})
				SetOpenAIHTTPResponseOwner(c, 9, 7)
				format := `{"model":"fixture",` + tc.body[1:]
				body := []byte(fmt.Sprintf(format, strings.Repeat("x", size-len(format)+2)))
				role := bytes.Index(body, []byte("user"))
				ctx := c.Request.Context()
				b.ReportAllocs()
				b.SetBytes(int64(len(body)))
				for b.Loop() {
					if tc.name == "rewrite" {
						body[role] ^= 1 // Toggle user/tser in the same buffer.
					}
					svc.WithOpenAIAgentMessageRecovery(ctx, c, body, "fixture-session", "fixture")
				}
			})
		}
	}
}

var issue1160RecoveryInputSink issue1160RecoveryInputObservation

func BenchmarkIssue1160RecoveryInput(b *testing.B) {
	// Synthetic helper work only: no owner store, admission, HTTP or WS transport.
	for _, mib := range []int{1, 10, 30, 70} {
		for _, scenario := range []string{"long_text", "many_messages", "tool_output", "escaped_text"} {
			var input string
			switch scenario {
			case "long_text":
				input = `"` + strings.Repeat("x", mib<<20) + `"`
			case "many_messages":
				item := `{"role":"user","content":"` + strings.Repeat("x", 1024) + `"}`
				input = `[` + strings.Repeat(item+",", (mib<<20)/(len(item)+1)) + item + `]`
			case "tool_output":
				input = `[{"type":"function_call","call_id":"c1"},{"type":"function_call_output","call_id":"c1","output":"` + strings.Repeat("x", mib<<20) + `"}]`
			case "escaped_text":
				input = `[{"role":"user","content":"` + strings.Repeat(`\u0078`, (mib<<20)/6) + `"}]`
			}
			body := []byte(`{"model":"fixture","input":` + input + `}`)
			want := issue1160RecoveryInputBaseline(body)
			if want != issue1160RecoveryInputCurrent(body) {
				b.Fatal("baseline/current helper observations differ")
			}
			for _, arm := range []string{"baseline", "current"} {
				b.Run(fmt.Sprintf("%s/%dMiB/%s", scenario, mib, arm), func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(len(body)))
					for b.Loop() {
						if arm == "baseline" {
							issue1160RecoveryInputSink = issue1160RecoveryInputBaseline(body)
						} else {
							issue1160RecoveryInputSink = issue1160RecoveryInputCurrent(body)
						}
					}
				})
			}
		}
	}
}

// Frozen ebc78dfd86ca2c719bf0f76c17553a93a83e12d5 byte predicates below;
// renamed only. Keep the candidate wrappers out of this oracle.
func issue1160ReadableIntentBaseline(body []byte) bool {
	input := gjson.GetBytes(body, "input")
	if input.Type == gjson.String {
		return openAI409ReadableText(input)
	}
	var latestUser gjson.Result
	summaryIntent := false
	for _, item := range input.Array() {
		kind, role := item.Get("type").String(), item.Get("role").String()
		if (kind == "message" || kind == "") && role == "user" {
			content := item.Get("content")
			empty := openAI409EmptyTextPlaceholder(content)
			if !empty || openAI409ReadableText(item.Get("summary")) {
				latestUser = item
				summaryIntent = false
			}
		}
		if kind == "agent_message" {
			summaryIntent = summaryIntent || openAI409ReadableText(item.Get("summary"))
		}
	}
	if latestUser.Exists() {
		// A later entirely opaque user request must not be replaced by an older
		// user's unrelated task. Opaque agent envelopes do not reset this intent.
		return openAI409ReadableText(latestUser.Get("content")) || openAI409ReadableText(latestUser.Get("summary")) || summaryIntent
	}
	return summaryIntent || openAI409ReadableText(gjson.GetBytes(body, "instructions"))
}

func openAI409EmptyTextPlaceholder(content gjson.Result) bool {
	if !content.Exists() || content.Type == gjson.Null {
		return true
	}
	if content.Type == gjson.String {
		return strings.TrimSpace(content.String()) == ""
	}
	if !content.IsArray() {
		return false
	}
	for _, part := range content.Array() {
		kind := part.Get("type").String()
		text := part.Get("text")
		if (kind != "input_text" && kind != "text" && kind != "output_text") || text.Type != gjson.String || strings.TrimSpace(text.String()) != "" {
			return false // Opaque/media/unknown parts may be a new task.
		}
	}
	return true
}

func issue1160CompletedToolsBaseline(body []byte) (openAIRecoveryToolCounts, string) {
	d := openAIRecoveryToolCounts{observed: true}
	calls, results := map[string]string{}, map[string]string{}
	for _, item := range gjson.GetBytes(body, "input").Array() {
		// External input neither needs nor supplies a completed invocation.
		if isStandaloneResponseInput(item) {
			continue
		}
		kind, id := item.Get("type").String(), item.Get("call_id").String()
		switch kind {
		case "function_call", "custom_tool_call", "function_call_output", "custom_tool_call_output", "tool_search_call", "tool_search_output":
			if id == "" || item.Get("call_id").Type != gjson.String {
				d.invalid++
			}
			if item.Get("status").Exists() && item.Get("status").String() != "completed" {
				d.incomplete++
			}
			if strings.HasSuffix(kind, "_output") {
				d.results++
				if results[id] != "" {
					d.duplicate++
				}
				// Discovery can carry callable schemas instead of a text result.
				hasOutput := item.Get("output").Exists() && item.Get("output").Type != gjson.Null
				if !hasOutput && (kind != "tool_search_output" || !item.Get("tools").IsArray()) {
					d.invalid++
				}
				results[id] = kind
			} else {
				d.calls++
				if calls[id] != "" {
					d.duplicate++
				}
				calls[id] = kind + "_output"
				if kind == "tool_search_call" {
					calls[id] = "tool_search_output"
				}
			}
		}
	}
	for id, kind := range calls {
		if results[id] == kind && id != "" {
			d.pairs++
		} else {
			d.unpaired++
		}
	}
	for id, kind := range results {
		if calls[id] != kind || id == "" {
			d.unpaired++
		}
	}
	switch {
	case d.invalid > 0:
		return d, "tool_invalid"
	case d.incomplete > 0:
		return d, "tool_incomplete"
	case d.duplicate > 0:
		return d, "tool_duplicate"
	case d.unpaired > 0:
		return d, "tool_unpaired"
	default:
		return d, ""
	}
}
