//go:build unit

package handler

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	middleware "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type chatHTTPSyncSettlement struct {
	httpDeliveryBilling
	started  chan service.UsageBillingEvent
	release  <-chan struct{}
	attempts atomic.Int32
}

func (r *chatHTTPSyncSettlement) ApplyUsage(ctx context.Context, cmd *service.UsageBillingCommand, usage *service.UsageLog) (*service.UsageBillingRecovery, error) {
	r.attempts.Add(1)
	event := service.UsageBillingEvent{Version: 1, Command: *cmd, Usage: *usage}
	select {
	case r.started <- event:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.release:
		return &service.UsageBillingRecovery{Event: event, Settled: true, Result: service.UsageBillingApplyResult{Applied: true}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestOpenAIChatHTTP_CompleteSSEBeforeBlockedDurableSettlement(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstreamPaths := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		upstreamPaths <- req.URL.Path
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Request-Id", "bench-chat-terminal")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5.4\",\"status\":\"in_progress\"}}\n\n"+
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"+
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5.4\",\"status\":\"completed\",\"usage\":{\"input_tokens\":9,\"output_tokens\":4,\"total_tokens\":13}}}\n\n")
	}))
	defer upstream.Close()

	release := make(chan struct{})
	var releaseOnce sync.Once
	allowBilling := func() { releaseOnce.Do(func() { close(release) }) }
	settlement := &chatHTTPSyncSettlement{started: make(chan service.UsageBillingEvent, 1), release: release}
	cfg := &config.Config{Default: config.DefaultConfig{RateMultiplier: 1}, Gateway: config.GatewayConfig{StreamDataIntervalTimeout: 30}}
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	group := &service.Group{ID: 3131, Platform: service.PlatformOpenAI, Status: service.StatusActive, Hydrated: true, RateMultiplier: 1}
	user := &service.User{ID: 3101, Balance: 100}
	key := &service.APIKey{ID: 3102, UserID: user.ID, User: user, GroupID: &group.ID, Group: group}
	account := service.Account{
		ID: 3103, GroupIDs: []int64{group.ID}, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true,
		Credentials: map[string]any{"api_key": "test-key", "base_url": upstream.URL},
	}
	accountRepo := openAIImagesFailoverAccountRepo{accounts: []service.Account{account}}
	billingCache := service.NewBillingCacheService(newHandlerInflightCache(user.Balance), nil, nil, nil, nil, nil, cfg, nil)
	defer billingCache.Stop()
	concurrency := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gateway := service.NewOpenAIGatewayService(accountRepo, nil, nil, settlement, nil, nil, nil, nil, cfg,
		nil, concurrency, service.NewBillingService(cfg, nil), nil, nil, repository.NewHTTPUpstream(cfg),
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	defer gateway.CloseOpenAIWSPool()
	h := NewOpenAIGatewayHandler(gateway, concurrency, billingCache, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg),
		nil, nil, nil, nil, cfg)
	handlerDone := make(chan struct{})
	router := gin.New()
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		defer close(handlerDone)
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: user.ID})
		defer middleware.ObserveChatDelivery(c)()
		h.ChatCompletions(c)
	})
	server := httptest.NewServer(router)
	defer server.Close()
	defer allowBilling()

	client := server.Client()
	client.Timeout = 5 * time.Second
	resp, err := client.Post(server.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	reader := bufio.NewReader(resp.Body)
	var wire strings.Builder
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		wire.WriteString(line)
		if line == "data: [DONE]\n" {
			blank, err := reader.ReadString('\n')
			require.NoError(t, err)
			require.Equal(t, "\n", blank, "the final SSE event must be completely flushed")
			break
		}
	}
	require.Contains(t, wire.String(), `"content":"hello"`)
	require.Contains(t, wire.String(), `"finish_reason":"stop"`)
	require.Contains(t, wire.String(), `"prompt_tokens":9`)
	require.Contains(t, wire.String(), `"completion_tokens":4`)
	require.Equal(t, "/v1/responses", <-upstreamPaths)

	select {
	case event := <-settlement.started:
		require.Equal(t, 9, event.Usage.InputTokens)
		require.Equal(t, 4, event.Usage.OutputTokens)
		require.Greater(t, event.Usage.ActualCost, 0.0)
	case <-time.After(3 * time.Second):
		t.Fatal("durable settlement was not reached")
	}
	select {
	case <-handlerDone:
		t.Fatal("handler returned before durable settlement completed")
	default:
	}

	allowBilling()
	tail, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Empty(t, tail, "no terminal data follows [DONE]")
	require.Equal(t, int32(1), settlement.attempts.Load())
}
