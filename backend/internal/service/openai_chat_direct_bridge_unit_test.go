//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestDirectChatOllamaOutputTokenClamp(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		want  int64
	}{
		{"custom cap", 4096, 4096},
		{"disabled cap", 0, 100000},
		{"below cap", 120000, 100000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			account := ollamaUpstreamTestAccount(PlatformDeepseek, 363)
			account.Credentials["api_protocol"] = APIProtocolResponses
			account.Extra[OllamaCloudMaxTokensCapExtraKey] = tc.limit
			upstream := &httpUpstreamRecorder{err: errors.New("stop after capture")}
			svc := &OpenAIGatewayService{cfg: rawChatCompletionsTestConfig(), httpUpstream: upstream}
			body := []byte(`{"model":"deepseek-chat","max_tokens":1000,"max_completion_tokens":100000,"messages":[{"role":"user","content":"hi"}]}`)
			c := adaptiveProtocolTestContext("/v1/chat/completions", body)
			_, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", "")
			require.Error(t, err)
			require.NotNil(t, upstream.lastReq)
			require.Equal(t, "https://ollama.com/v1/responses", upstream.lastReq.URL.String())
			require.Equal(t, tc.want, gjson.GetBytes(upstream.lastBody, "max_output_tokens").Int())
			require.False(t, gjson.GetBytes(upstream.lastBody, "max_tokens").Exists())
			require.False(t, gjson.GetBytes(upstream.lastBody, "max_completion_tokens").Exists())
		})
	}
}

func TestOpenAIChatDirectBridgeMixedCaseMessages(t *testing.T) {
	body := []byte(`{"model":"gpt-5.4","Messages":[{"role":"user","content":"hello"}],"input":[]}`)
	for _, cached := range []bool{false, true} {
		c := adaptiveProtocolTestContext("/v1/chat/completions", body)
		if cached {
			SetOpenAIRequestEnvelope(c, ParseOpenAIRequestEnvelopeValidated(body))
		}
		account := rawChatCompletionsTestAccount()
		account.Credentials["api_protocol"] = APIProtocolResponses
		upstream := &httpUpstreamRecorder{err: errors.New("stop after capture")}
		svc := &OpenAIGatewayService{cfg: rawChatCompletionsTestConfig(), httpUpstream: upstream}
		_, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", "")
		require.Error(t, err)
		require.Equal(t, "hello", gjson.GetBytes(upstream.lastBody, "input.0.content").String(), "cached=%t", cached)
	}
}

func TestOpenAIChatEnvelopeForwardContext(t *testing.T) {
	body := []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"high"}`)
	c := adaptiveProtocolTestContext("/v1/chat/completions", body)
	account := rawChatCompletionsTestAccount()
	account.Credentials["api_protocol"] = APIProtocolResponses
	upstream := &httpUpstreamRecorder{err: errors.New("stop after capture")}
	svc := &OpenAIGatewayService{cfg: rawChatCompletionsTestConfig(), httpUpstream: upstream}
	var first *OpenAIRequestEnvelope
	for range 2 {
		upstream.lastReq = nil
		_, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", "")
		require.Error(t, err)
		require.NotNil(t, upstream.lastReq)
		ctx := upstream.lastReq.Context()
		env := OpenAIRequestEnvelopeFromGin(c, body)
		require.NotNil(t, env)
		require.Same(t, env, OpenAIRequestEnvelopeFor(ctx, body))
		effort, ok := observationEffort(ctx)
		require.True(t, ok)
		require.Equal(t, "high", effort)
		if first == nil {
			first = env
		} else {
			require.Same(t, first, env)
		}
	}
}
