package service

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"unsafe"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
	"golang.org/x/net/http/httpguts"
)

const openAICodexRoutingHintHeader = "x-codex-routing-hint"

// setOpenAICodexRoutingHint mirrors the Codex backend routing-hint contract for
// OpenAI OAuth requests. The request model must already be the final upstream
// slug and serviceTier must already reflect any local policy rewrite/filter.
func setOpenAICodexRoutingHint(headers http.Header, account *Account, model string, serviceTier string) {
	if headers == nil {
		return
	}

	// The routing hint is gateway-owned. Strip every spelling before deciding
	// whether to synthesize it so API-key/provider credential paths cannot pass
	// through a caller- or account-override-supplied hint. http.Header.Del only
	// removes the canonical map key; inbound maps can contain raw lowercase keys.
	deleteOpenAIHeaderEqualFold(headers, openAICodexRoutingHintHeader)
	if account == nil || !account.IsOpenAIOAuthLike() {
		return
	}

	model = strings.TrimSpace(model)
	if model == "" || strings.ContainsAny(model, ";=") {
		return
	}

	// Codex treats "default" as an explicit standard-routing sentinel, not as a
	// service tier sent to the backend. Fast follows the gateway's existing
	// canonicalization and therefore becomes "priority"; flex and ultrafast
	// stay as themselves.
	canonicalTier := normalizedOpenAIServiceTierValue(serviceTier)
	// Keep the hint to the effective tiers Codex itself selects. default,
	// missing, auto, and scale remain model-only rather than expanding the
	// ChatGPT routing protocol here.
	switch canonicalTier {
	case OpenAIFastTierPriority, OpenAIFastTierFlex, OpenAIFastTierUltrafast:
	default:
		canonicalTier = ""
	}

	hint := "model=" + model
	if canonicalTier != "" {
		hint += ";tier=" + canonicalTier
	}
	if !httpguts.ValidHeaderFieldValue(hint) {
		return
	}
	headers.Set(openAICodexRoutingHintHeader, hint)
}

func deleteOpenAIHeaderEqualFold(headers http.Header, name string) {
	if headers == nil {
		return
	}
	name = strings.TrimSpace(name)
	for key := range headers {
		if strings.EqualFold(strings.TrimSpace(key), name) {
			delete(headers, key)
		}
	}
}

func setOpenAICodexRoutingHintFromBody(headers http.Header, account *Account, body []byte) {
	if headers == nil {
		return
	}
	if account == nil || !account.IsOpenAIOAuthLike() {
		deleteOpenAIHeaderEqualFold(headers, openAICodexRoutingHintHeader)
		return
	}
	model, tier := openAIRoutingFields(body)
	setOpenAICodexRoutingHint(headers, account, model, tier)
}

// logOpenAIRoutingDiagnostics records only gateway-derived routing state. In
// particular, it deliberately does not include any header values, tokens, or
// credentials because these diagnostics run on authentication-bearing paths.
func logOpenAIRoutingDiagnostics(
	ctx context.Context,
	account *Account,
	transport string,
	model string,
	serviceTier string,
	hintGenerated bool,
	wsAffinityDecision string,
) {
	if ctx == nil {
		ctx = context.Background()
	}
	accountID := int64(0)
	if account != nil {
		accountID = account.ID
	}

	logger.FromContext(ctx).Debug("openai routing decision",
		zap.String("component", "service.openai_routing"),
		zap.String("transport", strings.TrimSpace(transport)),
		zap.Int64("account_id", accountID),
		zap.String("final_model", strings.TrimSpace(model)),
		zap.String("final_service_tier", normalizedOpenAIServiceTierValue(serviceTier)),
		zap.Bool("routing_hint_generated", hintGenerated),
		zap.String("ws_affinity_decision", strings.TrimSpace(wsAffinityDecision)),
	)
}

func logOpenAIRoutingDiagnosticsFromBody(
	ctx context.Context,
	account *Account,
	transport string,
	headers http.Header,
	body []byte,
	wsAffinityDecision string,
) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !logger.FromContext(ctx).Core().Enabled(zap.DebugLevel) {
		return
	}
	model, tier := openAIRoutingFields(body)
	logOpenAIRoutingDiagnostics(
		ctx,
		account,
		transport,
		model,
		tier,
		strings.TrimSpace(headers.Get(openAICodexRoutingHintHeader)) != "",
		wsAffinityDecision,
	)
}

func openAIRoutingFields(body []byte) (model, tier string) {
	root := parseRawJSONView(body)
	model = root.Get("model").String()
	if bytes.Contains(body, []byte("service_tier")) || (bytes.Contains(body, []byte(`\u00`)) && JSONMayEscapePlainASCII(body)) {
		tier = root.Get("service_tier").String()
	}
	return model, tier
}

type openAIOutboundWireMetaKey struct{}

// The assembled body must remain immutable while its metadata is attached.
type openAIOutboundWireMeta struct {
	bodyPtr              *byte
	bodyLen              int
	model, serviceTier   string
	fromChatDirectBridge bool
}

func withOpenAIOutboundWireMeta(ctx context.Context, body []byte, model, serviceTier string, fromChatDirectBridge bool) context.Context {
	return context.WithValue(ctx, openAIOutboundWireMetaKey{}, &openAIOutboundWireMeta{
		bodyPtr: unsafe.SliceData(body), bodyLen: len(body),
		model: model, serviceTier: serviceTier, fromChatDirectBridge: fromChatDirectBridge,
	})
}

func openAIOutboundWireMetaFor(ctx context.Context, body []byte) *openAIOutboundWireMeta {
	m, _ := ctx.Value(openAIOutboundWireMetaKey{}).(*openAIOutboundWireMeta)
	if m != nil && len(body) == m.bodyLen && len(body) > 0 && unsafe.SliceData(body) == m.bodyPtr {
		return m
	}
	return nil
}
