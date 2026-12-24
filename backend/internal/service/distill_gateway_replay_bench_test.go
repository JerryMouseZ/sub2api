//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type distillGatewayBenchRepository struct {
	*gatewayProtocolAdmissionRepo
}

func (r *distillGatewayBenchRepository) GetOpenAITurnAdmission(context.Context, int64) (*Account, *Account, error) {
	return r.account, nil, nil
}

// Use the HTTP entry envelope, a neutral gateway account, and the ordinary
// final-admission reader. No database or model-network latency is simulated.
func BenchmarkDistillGatewayChatForward1370KB(b *testing.B) {
	body := distillBenchmarkBody(b)
	runDistillGatewayChatForwardBenchmark(b, body)
}

func BenchmarkDistillGatewayChineseHistory1370KB(b *testing.B) {
	const sample = "这是一段合成的中文对话记录，用于核对网关长请求的转换与性能。\n"
	content := strings.Repeat(sample, 1370000/(28*len(sample)))
	messages := make([]map[string]string, 28)
	for i := range messages {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		messages[i] = map[string]string{"role": role, "content": content}
	}
	body, err := json.Marshal(map[string]any{
		"model": "gpt-5.4", "stream": false, "prompt_cache_key": "synthetic",
		"messages": messages, "metadata": map[string]string{"user_id": "synthetic-session"},
	})
	if err != nil {
		b.Fatal(err)
	}
	runDistillGatewayChatForwardBenchmark(b, body)
}

func runDistillGatewayChatForwardBenchmark(b *testing.B, body []byte) {
	env, valid := ParseOpenAIRequestEnvelope(body)
	if !valid {
		b.Fatal("invalid benchmark request")
	}
	gin.SetMode(gin.ReleaseMode)
	fixture, ctx := gatewayProtocolFixture(PlatformOpenAI)
	fixture.account.Credentials["base_url"] = "http://upstream.example"
	repo := &distillGatewayBenchRepository{gatewayProtocolAdmissionRepo: fixture}
	ctx = WithGatewayOpenAISelection(ctx, "gpt-5.4", "gpt-5.4")
	svc := &OpenAIGatewayService{
		cfg:          structuredInputRetryTestConfig(),
		accountRepo:  repo,
		httpUpstream: distillBenchUpstream{},
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for b.Loop() {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(body)).WithContext(ctx)
		c.Set("api_key", &APIKey{GroupID: &fixture.group.ID, AllowLongContext: true})
		SetOpenAIRequestEnvelope(c, env)
		result, err := svc.ForwardAsChatCompletions(c.Request.Context(), c, fixture.account, body, "synthetic", "")
		if err != nil || result == nil || result.Usage.OutputTokens != 2 || recorder.Code != 200 || !strings.Contains(recorder.Body.String(), "summary") {
			outputTokens := -1
			if result != nil {
				outputTokens = result.Usage.OutputTokens
			}
			b.Fatalf("forward failed: err=%v output_tokens=%d status=%d body_has_summary=%t response=%s", err, outputTokens, recorder.Code, strings.Contains(recorder.Body.String(), "summary"), recorder.Body.String()[:min(1024, recorder.Body.Len())])
		}
	}
}
