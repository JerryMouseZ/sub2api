package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
	"unsafe"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const directChatCacheKey = "__openai_direct_chat"

// Request bodies are immutable for the lifetime of a Gin request. Keep a
// pointer (not uintptr) so the allocator cannot recycle a cached address.
type directChatEntry struct {
	plainStringsValidated bool

	data    *byte
	length  int
	mode    string
	request apicompat.ChatCompletionsRequest
	keys    sync.Map // upstream model -> unscoped compat key
}

func directChatRequest(c *gin.Context, body []byte, mode string) (*directChatEntry, error) {
	data := unsafe.SliceData(body)
	var entries []*directChatEntry
	if c != nil {
		v, _ := c.Get(directChatCacheKey)
		switch cached := v.(type) {
		case *directChatEntry:
			entries = []*directChatEntry{cached}
		case *[4]*directChatEntry:
			entries = cached[:]
		}
	}
	for _, e := range entries {
		if e == nil {
			break
		}
		if e.data == data && e.length == len(body) && e.mode == mode {
			return e, nil
		}
	}
	e := &directChatEntry{data: data, length: len(body), mode: mode}
	if mode != "standard" || !e.parseStandard(c, body) {
		if err := parseChatRequestForBridge(body, mode, &e.request); err != nil {
			return nil, err
		}
	}
	if c != nil {
		// Publish an immutable snapshot. Keep parsed requests and their
		// model-specific keys local to this Gin context, never on the envelope.
		if entries == nil {
			c.Set(directChatCacheKey, e)
		} else {
			// Bounded FIFO, newest first. Cache hits leave insertion order intact.
			next := &[4]*directChatEntry{e}
			copy(next[1:], entries)
			c.Set(directChatCacheKey, next)
		}
	}
	return e, nil
}

func (e *directChatEntry) parseStandard(c *gin.Context, body []byte) bool {
	if env := OpenAIRequestEnvelopeFromGin(c, body); env != nil && env.chat.eligible {
		if !env.chat.decode(body, &e.request) {
			// Decode the original body for exact type errors and offsets.
			return false
		}
		e.plainStringsValidated = !env.chat.hasUnicodeEscape
		return true
	}
	var scanner chatBodyScanner
	if !scanner.parse(body, &e.request) {
		return false
	}
	e.plainStringsValidated = !scanner.hasUnicodeEscape
	return true
}

func (e *directChatEntry) compatKey(model string) string {
	if key, ok := e.keys.Load(model); ok {
		if value, ok := key.(string); ok {
			return value
		}
	}
	key := deriveCompatPromptCacheKey(&e.request, model)
	e.keys.Store(model, key)
	return key
}

// Input shadows the embedded required field while marshaling the header.
type directChatHeader struct {
	*apicompat.ResponsesRequest
	Input json.RawMessage `json:"input,omitempty"`
}

type codexOAuthResponsesWireRequest struct {
	Input json.RawMessage `json:"input,omitempty"`
	*apicompat.ResponsesRequest
	Instructions   string         `json:"instructions"`
	ClientMetadata map[string]any `json:"client_metadata,omitempty"`
}

// The converter and PreserveChatToolFileIDs both produce input via
// json.Marshal. Copy that already compact, HTML-escaped value exactly once.
func marshalDirectChatWire(header any, rawInput json.RawMessage, alreadyMarshaled bool) ([]byte, error) {
	encoded, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	if !alreadyMarshaled {
		// Verbatim RawMessage values may still need whitespace compaction
		// and HTML escaping. Converted Chat input never takes this path.
		rawInput, err = json.Marshal(rawInput)
		if err != nil {
			return nil, err
		}
	}
	if rawInput == nil {
		rawInput = json.RawMessage("null")
	}
	if len(rawInput) == 0 {
		return nil, fmt.Errorf("empty input JSON")
	}
	return joinDirectChatWire(encoded, directChatInputKey, rawInput, directChatObjectEnd), nil
}

// Read-only wire fragments. bytes.Join copies these and the borrowed content
// into one exact-sized result without zeroing the output buffer first.
var (
	directChatComma           = []byte(",")
	directChatObjectEnd       = []byte("}")
	directChatInputKey        = []byte(`"input":`)
	directChatInputStart      = []byte(`"input":[`)
	directChatInputEnd        = []byte("]}")
	directChatEmptyInput      = []byte(`"input":[]}`)
	directChatNullInput       = []byte(`"input":null}`)
	directChatEmptyString     = []byte(`""`)
	directChatSystemPrefix    = []byte(`{"type":"message","role":"system","content":`)
	directChatDeveloperPrefix = []byte(`{"type":"message","role":"developer","content":`)
	directChatUserPrefix      = []byte(`{"type":"message","role":"user","content":`)
	directChatAssistantPrefix = []byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":`)
	directChatAssistantEnd    = []byte("}]}")
)

func appendDirectChatHeaderSegments(segs [][]byte, encoded []byte) [][]byte {
	segs = append(segs, encoded[:len(encoded)-1])
	if len(encoded) > 2 {
		segs = append(segs, directChatComma)
	}
	return segs
}

func joinDirectChatWire(encoded []byte, tail ...[]byte) []byte {
	var buf [6][]byte
	segs := appendDirectChatHeaderSegments(buf[:0], encoded)
	return bytes.Join(append(segs, tail...), nil)
}

func appendDirectChatHeader(body, encoded []byte) []byte {
	body = append(body, encoded[:len(encoded)-1]...)
	if len(encoded) > 2 {
		body = append(body, ',')
	}
	return append(body, directChatInputKey...)
}

func hasDirectChatLegacyCalls(msgs []apicompat.ChatMessage) bool {
	return slices.ContainsFunc(msgs, func(m apicompat.ChatMessage) bool {
		return (m.Role == "assistant" && m.FunctionCall != nil && len(m.ToolCalls) == 0) ||
			(m.Role == "function" && m.ToolCallID == "")
	})
}

const directChatNonPlainLimit = 4096

// Bound the input we need to convert separately before allocating any segments.
// Plain turns borrow their content regardless of its size.
func directChatNeedsFallback(msgs []apicompat.ChatMessage, trustedStrings bool) bool {
	// Bound descriptor storage for histories with many short turns.
	if len(msgs) > chatIndexMaxMessages {
		return true
	}
	if hasDirectChatLegacyCalls(msgs) {
		// Legacy pairing needs the full history, including later reserved IDs.
		return true
	}
	nonPlainBytes := 0
	for i := range msgs {
		m := &msgs[i]
		if prefix, _, _ := directChatPlainTurn(m, m.Role == "assistant" || !trustedStrings); prefix != nil {
			continue
		}
		nonPlainBytes += len(m.Content)
		switch m.Role {
		case "assistant":
			nonPlainBytes += len(m.ReasoningContent)
			for j := range m.ToolCalls {
				call := &m.ToolCalls[j]
				nonPlainBytes += 96 + len(call.ID) + len(call.Function.Name) + len(call.Function.Arguments)
				if nonPlainBytes > directChatNonPlainLimit {
					return true
				}
			}
		case "tool", "function":
			nonPlainBytes += 96 + len(m.ToolCallID)
		}
		if nonPlainBytes > directChatNonPlainLimit {
			return true
		}
	}
	return false
}

func marshalDirectChatMessages(encoded []byte, msgs []apicompat.ChatMessage, promotedAll, trustedStrings bool) ([]byte, error) {
	if promotedAll {
		return joinDirectChatWire(encoded, directChatEmptyInput), nil
	}
	if directChatNeedsFallback(msgs, trustedStrings) {
		body := make([]byte, 0, len(encoded)+apicompat.ChatMessagesResponsesInputCapHint(msgs)+12)
		body = appendDirectChatHeader(body, encoded)
		body, err := apicompat.AppendChatMessagesResponsesInputJSON(body, msgs, false, trustedStrings)
		if err != nil {
			return nil, err
		}
		return append(body, '}'), nil
	}

	var segBuf [64][]byte
	segs := appendDirectChatHeaderSegments(segBuf[:0], encoded)
	headerLen := len(segs)
	for i := range msgs {
		m := &msgs[i]
		// Any larger token had to pass the plain-turn check above. Avoid
		// scanning multi-MiB assistant or untrusted strings a second time.
		validate := len(m.Content) <= directChatNonPlainLimit && (m.Role == "assistant" || !trustedStrings)
		prefix, raw, suffix := directChatPlainTurn(m, validate)
		if prefix == nil {
			// A complex turn may emit zero, one, or several items. Keep the
			// converter's internal commas and borrow only the array contents.
			turn, err := apicompat.AppendChatMessagesResponsesInputJSON(nil, msgs[i:i+1], false, trustedStrings)
			if err != nil {
				return nil, err
			}
			if string(turn) == "null" {
				continue
			}
			raw = turn[1 : len(turn)-1]
		}
		if len(segs) == headerLen {
			segs = append(segs, directChatInputStart)
		} else {
			segs = append(segs, directChatComma)
		}
		if prefix == nil {
			segs = append(segs, raw)
		} else {
			segs = append(segs, prefix, raw, suffix)
		}
	}
	if len(segs) == headerLen {
		return bytes.Join(append(segs, directChatNullInput), nil), nil
	}
	return bytes.Join(append(segs, directChatInputEnd), nil), nil
}

// A nil prefix delegates the turn to the converter.
func directChatPlainTurn(m *apicompat.ChatMessage, validate bool) (prefix, raw, suffix []byte) {
	raw = m.Content
	suffix = directChatObjectEnd
	switch m.Role {
	case "system":
		prefix = directChatSystemPrefix
	case "developer":
		prefix = directChatDeveloperPrefix
	case "user":
		prefix = directChatUserPrefix
	case "assistant":
		if m.FunctionCall != nil || len(m.ToolCalls) != 0 || m.ReasoningContent != "" || len(raw) <= 2 {
			return nil, nil, nil
		}
		prefix, suffix = directChatAssistantPrefix, directChatAssistantEnd
	default:
		return nil, nil, nil
	}
	if len(raw) == 0 {
		raw = directChatEmptyString
	} else if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, nil, nil
	} else if validate && !apicompat.CanonicalChatText(raw) {
		// Assistant output is re-marshaled. When another turn disabled
		// request-wide trust, independently validate this token as well.
		return nil, nil, nil
	}
	return prefix, raw, suffix
}

func directSystemText(raw json.RawMessage, oauth bool) (string, bool) {
	if len(raw) == 0 {
		return "", true
	}
	var text string
	if raw[0] != '[' {
		err := json.Unmarshal(raw, &text)
		return text, err == nil
	}
	var parts []apicompat.ChatContentPart
	if json.Unmarshal(raw, &parts) != nil {
		return "", false
	}
	var b strings.Builder
	lossless := true
	for _, part := range parts {
		if part.Type == "text" {
			b.WriteString(part.Text)
		}
		if part.Type != "text" || (!oauth && len(part.PromptCacheBreakpoint) > 0) {
			lossless = false
		}
	}
	return b.String(), lossless
}

type directChatTransform struct {
	callNames      []string
	legacy         bool
	contentChanged bool
	promotedAll    bool
}

// Copy only the message headers we need to change. The converter reads
// Content and tool arguments without mutating their backing storage.
func prepareDirectChat(req *apicompat.ChatCompletionsRequest, oauth bool) (directChatTransform, error) {
	var transform directChatTransform
	prefix := oauth && usesCacheableCodexDeveloperPrefix(req.Model)
	keep := strings.EqualFold(strings.TrimSpace(gjson.GetBytes(req.ResponseFormat, "type").String()), "json_object")
	// apicompat reserves existing IDs when assigning legacy call_legacy_N
	// IDs. In mixed histories, keep the original IDs until pairing is done.
	transform.legacy = oauth && hasDirectChatLegacyCalls(req.Messages)
	var instructions []string
	var out []apicompat.ChatMessage
	for i, msg := range req.Messages {
		changed, omit := false, false
		if msg.Role == "system" {
			msg.Role = "developer"
			changed = true
			if !prefix {
				text, lossless := directSystemText(msg.Content, oauth)
				if text != "" {
					instructions = append(instructions, text)
				}
				omit = lossless && !keep
			}
		}
		if oauth && !omit {
			if len(msg.Content) > 0 && msg.Content[0] == '[' && bytes.Contains(msg.Content, []byte("prompt_cache_breakpoint")) {
				var edits []jsonSpanEdit
				if err := collectOpenAIContentBreakpointEdits(parseRawJSONView(msg.Content), &edits); err != nil {
					return transform, err
				}
				var ok bool
				transform.contentChanged = true
				msg.Content, ok = applyJSONSpanEdits(msg.Content, edits)
				if !ok {
					return transform, fmt.Errorf("strip chat content breakpoint")
				}
				changed = true
			}
			if !transform.legacy {
				if id := normalizeCodexCallID(msg.ToolCallID); id != msg.ToolCallID {
					msg.ToolCallID = id
					changed = true
				}
				if msg.Role == "assistant" {
					copied := false
					for j, call := range msg.ToolCalls {
						transform.callNames = append(transform.callNames, call.Function.Name)
						id, name := normalizeCodexCallID(call.ID), directCallName(call.Function.Name)
						if id == call.ID && name == call.Function.Name {
							continue
						}
						if !copied {
							msg.ToolCalls = slices.Clone(msg.ToolCalls)
							copied, changed = true, true
						}
						msg.ToolCalls[j].ID = id
						msg.ToolCalls[j].Function.Name = name
					}
				}
			}
		}
		if changed && out == nil {
			out = make([]apicompat.ChatMessage, i, len(req.Messages))
			copy(out, req.Messages[:i])
		}
		if out != nil && !omit {
			out = append(out, msg)
		}
	}
	if out != nil {
		transform.promotedAll = len(out) == 0
		req.Messages = out
	}
	if len(instructions) > 0 {
		if strings.TrimSpace(req.Instructions) != "" {
			instructions = append(instructions, req.Instructions)
		}
		req.Instructions = strings.Join(instructions, "\n\n")
	}
	return transform, nil
}

func directCallName(name string) string {
	if strings.TrimSpace(name) == "" {
		return "tool"
	}
	return aliasOpenAIOAuthReservedToolName(name)
}

// Legacy function_call IDs only exist after conversion. Patch those small
// items, leaving the rest of the input array opaque.
func normalizeDirectLegacyCalls(req *apicompat.ResponsesRequest, names *[]string) error {
	var edits []jsonSpanEdit
	var err error
	parseRawJSONView(req.Input).ForEach(func(_, item gjson.Result) bool {
		typ := item.Get("type").String()
		if typ != "function_call" && typ != "function_call_output" {
			return true
		}
		raw := item.Raw
		id := item.Get("call_id").String()
		if next := normalizeCodexCallID(id); next != id {
			raw, err = sjson.Set(raw, "call_id", next)
			if err != nil {
				return false
			}
		}
		if typ == "function_call" {
			name := item.Get("name").String()
			*names = append(*names, name)
			if directCallName(name) != name {
				raw, err = sjson.Set(raw, "name", directCallName(name))
				if err != nil {
					return false
				}
			}
		}
		if raw != item.Raw {
			edit, ok := newJSONSpanEdit(item, raw)
			if !ok {
				err = fmt.Errorf("locate legacy call")
				return false
			}
			edits = append(edits, edit)
		}
		return true
	})
	if err != nil {
		return err
	}
	input, ok := applyJSONSpanEdits(req.Input, edits)
	if !ok {
		return fmt.Errorf("rewrite legacy calls")
	}
	req.Input = input
	return nil
}

// Only tool names participate in collision detection. Never decode tool
// parameters, arguments, or the conversation to build the reverse mapping.
func normalizeDirectTools(req *apicompat.ResponsesRequest, calls []string) (map[string]string, error) {
	owners := make(map[string]string)
	var reverse map[string]string
	var conflict error
	alias := func(name string) string {
		next := aliasOpenAIOAuthReservedToolName(name)
		original := name
		if next != name {
			original = strings.TrimSpace(name)
			if reverse == nil {
				reverse = make(map[string]string)
			}
			reverse[next] = original
		}
		if prev, ok := owners[next]; ok && prev != original && conflict == nil {
			conflict = fmt.Errorf("tool names %q and %q both normalize to %q", prev, original, next)
		}
		owners[next] = original
		return next
	}
	req.Tools = slices.DeleteFunc(req.Tools, func(t apicompat.ResponsesTool) bool { return t.Type == "function" && strings.TrimSpace(t.Name) == "" })
	for i := range req.Tools {
		t := &req.Tools[i]
		if t.Type == "function" {
			t.Name = alias(t.Name)
		}
	}
	choice := parseRawJSONView(req.ToolChoice)
	typ := strings.TrimSpace(choice.Get("type").String())
	if strings.EqualFold(typ, "allowed_tools") || strings.EqualFold(typ, "function") {
		var edits []jsonSpanEdit
		var visit func(gjson.Result)
		visit = func(tool gjson.Result) {
			switch strings.ToLower(strings.TrimSpace(tool.Get("type").String())) {
			case "allowed_tools", "namespace":
				tool.Get("tools").ForEach(func(_, child gjson.Result) bool { visit(child); return true })
			case "function":
				for _, path := range []string{"name", "function.name"} {
					v := tool.Get(path)
					if v.Type == gjson.String {
						if next := alias(v.Str); next != v.Str {
							edit, ok := newJSONSpanEdit(v, fmt.Sprintf("%q", next))
							if ok {
								edits = append(edits, edit)
							}
						}
					}
				}
			}
		}
		visit(choice)
		if len(edits) > 0 {
			updated, ok := applyJSONSpanEdits(req.ToolChoice, edits)
			if !ok {
				return nil, fmt.Errorf("rewrite tool choice")
			}
			req.ToolChoice = updated
			choice = parseRawJSONView(updated)
		}
	}
	for _, name := range calls {
		alias(name)
	}
	if conflict != nil {
		return nil, conflict
	}
	if typ != "" && typ != "allowed_tools" {
		name := strings.TrimSpace(choice.Get("name").String())
		if typ == "function" && choice.Get("function").Exists() {
			var err error
			req.ToolChoice, err = sjson.DeleteBytes(req.ToolChoice, "function")
			if err != nil {
				return nil, err
			}
		}
		if !slices.ContainsFunc(req.Tools, func(t apicompat.ResponsesTool) bool {
			return t.Type == typ && (typ != "function" || strings.TrimSpace(t.Name) == name)
		}) {
			req.ToolChoice = json.RawMessage(`"auto"`)
		}
	}
	return reverse, nil
}

func (s *OpenAIGatewayService) directChatWire(ctx context.Context, c *gin.Context, a *Account, r *apicompat.ResponsesRequest, key string, transform directChatTransform) (any, error) {
	// The converter emits null for zero messages. Promotion of the last
	// system message must leave an empty Responses input array.
	if transform.promotedAll {
		r.Input = json.RawMessage("[]")
	}
	if !a.UsesOpenAICodexProtocol() {
		if a.Type == AccountTypeAPIKey && strings.TrimSpace(r.PromptCacheKey) == "" {
			r.PromptCacheKey = key
		}
		if a.IsOpenAIApiKey() && openai.IsGPT61SolModelSpelling(r.Model) {
			return codexOAuthResponsesWireRequest{ResponsesRequest: r, Instructions: r.Instructions}, nil
		}
		return directChatHeader{ResponsesRequest: r}, nil
	}
	r.Model = strings.TrimSpace(r.Model)
	r.DeepSeekRequestFields = apicompat.DeepSeekRequestFields{}
	r.Store = new(bool)
	r.Stream = true
	r.MaxOutputTokens, r.Temperature, r.TopP = nil, nil, nil
	r.Stop, r.PromptCacheOptions = nil, nil
	if r.Reasoning != nil && !slices.Contains(r.Include, "reasoning.encrypted_content") {
		r.Include = append(r.Include, "reasoning.encrypted_content")
	}
	if transform.legacy {
		if err := normalizeDirectLegacyCalls(r, &transform.callNames); err != nil {
			return nil, err
		}
	}
	reverse, err := normalizeDirectTools(r, transform.callNames)
	if err != nil {
		return nil, err
	}
	setCodexToolNameReverse(c, reverse)
	if isCodexSparkModel(r.Model) {
		r.Instructions = codexSparkInstructions(r.Instructions)
		r.Tools = slices.DeleteFunc(r.Tools, func(t apicompat.ResponsesTool) bool { return t.Type == "image_generation" })
	}
	meta := map[string]any{"model": r.Model, "prompt_cache_key": key}
	s.applyCodexAccountIdentityOrHarvestPinMap(ctx, a, codexAccountIdentitySource(c, a), getAPIKeyIDFromContext(c), r.Model, meta, codexClientSessionID(c))
	r.PromptCacheKey, _ = meta["prompt_cache_key"].(string)
	metadata, _ := meta["client_metadata"].(map[string]any)
	return codexOAuthResponsesWireRequest{ResponsesRequest: r, Instructions: r.Instructions, ClientMetadata: metadata}, nil
}

// Chat conversion has already resolved max_tokens and max_completion_tokens
// into max_output_tokens. Apply the Responses endpoint cap to that final value.
func clampDirectChatOllamaOutputTokens(account *Account, req *apicompat.ResponsesRequest) {
	if req.MaxOutputTokens == nil || account == nil || account.Type != AccountTypeAPIKey {
		return
	}
	if !isOllamaCloudOutboundBaseURL(ollamaCloudResponsesUpstreamBaseURL(account)) {
		return
	}
	if limit := ollamaCloudMaxTokensCap(account); limit > 0 && int64(*req.MaxOutputTokens) > limit {
		capped := int(limit)
		req.MaxOutputTokens = &capped
	}
}

func (s *OpenAIGatewayService) applyDirectChatPolicy(ctx context.Context, a *Account, r *apicompat.ResponsesRequest) error {
	model := r.Model
	// Chat conversion carries only effort and summary, never experimental.persistent.
	if a.Platform == PlatformOpenAI && r.Reasoning != nil && isGPT63PersistentEffort(model, r.Reasoning.Effort) {
		var maxEffort, over string
		if p, ok := ctx.Value(openAIReasoningEffortPolicyContextKey{}).(openAIReasoningEffortPolicy); ok {
			maxEffort, over = p.maxEffort, p.overLimit
		} else if g, _ := ctx.Value(ctxkey.Group).(*Group); IsGroupContextValid(g) && (g.Platform == PlatformOpenAI || g.Platform == PlatformComposite || g.Platform == PlatformAnthropic) {
			maxEffort, over = g.MaxReasoningEffort, g.MaxReasoningEffortOverLimit
		}
		if _, ok := reasoningEffortRank(maxEffort); ok {
			maxEffort = NormalizeMaxReasoningEffort(maxEffort)
			if NormalizeMaxReasoningEffortOverLimit(over) == ReasoningEffortOverLimitDeny {
				return &ReasoningEffortOverLimitError{Requested: "disabled", Max: maxEffort}
			}
			r.Reasoning.Effort = maxEffort
		}
	}
	if (r.Reasoning == nil || r.Reasoning.Effort != "none") && (openai.IsGPT6SolOrLunaModelSpelling(model) || openai.IsGPT61SolModelSpelling(model) || usesCacheableCodexDeveloperPrefix(model)) {
		r.Temperature, r.TopP = nil, nil
		r.Include = slices.DeleteFunc(r.Include, func(v string) bool { return v == "message.output_text.logprobs" })
	}
	normalizeResponsesRequestServiceTier(r)
	if forced := openAIGroupForcedServiceTier(ctx, a, model); forced != "" {
		r.ServiceTier = forced
	}
	if r.ServiceTier == "" {
		if s.shouldForceOpenAIFastPriorityForMissingTier(ctx, a, model) {
			r.ServiceTier = OpenAIFastTierPriority
		}
		return nil
	}
	action, msg := s.evaluateOpenAIFastPolicy(ctx, a, model, r.ServiceTier)
	switch action {
	case BetaPolicyActionBlock:
		if msg == "" {
			msg = fmt.Sprintf("openai service_tier=%s is not allowed for model %s", r.ServiceTier, model)
		}
		return &OpenAIFastBlockedError{Message: msg}
	case BetaPolicyActionFilter:
		r.ServiceTier = ""
	case OpenAIFastPolicyActionForcePriority:
		r.ServiceTier = OpenAIFastTierPriority
	}
	return nil
}

// Scan the body once, replacing only message content values with null in a
// small private buffer. encoding/json still owns all field and type mapping.
// On any ambiguity discard the partial view and let the normal parser decide.
func tryParseStandardChatRequestZeroCopy(body []byte, dst *apicompat.ChatCompletionsRequest) bool {
	var scanner chatBodyScanner
	return scanner.parse(body, dst)
}

func (p *chatBodyScanner) parse(body []byte, dst *apicompat.ChatCompletionsRequest) bool {
	*p = chatBodyScanner{body: body, raw: unsafe.String(unsafe.SliceData(body), len(body)),
		header: make([]byte, 0, 512), contents: make([]json.RawMessage, 0, 8)}
	if !p.value(0, chatRoot) || p.peek() != 0 || p.pos != len(body) || !p.messages {
		return false
	}
	p.header = append(p.header, body[p.copied:]...)
	var req apicompat.ChatCompletionsRequest
	if json.Unmarshal(p.header, &req) != nil || len(req.Messages) != len(p.contents) {
		return false
	}
	for i, raw := range p.contents {
		req.Messages[i].Content = raw
	}
	*dst = req
	return true
}

type chatBodyScanner struct {
	hasUnicodeEscape bool

	body        []byte
	raw         string
	pos, copied int
	messages    bool
	header      []byte
	contents    []json.RawMessage
}

type chatScanScope uint8

const (
	chatNested chatScanScope = iota
	chatRoot
	chatMessages
	chatMessageObject
	chatContent
)

func (p *chatBodyScanner) peek() byte {
	p.pos = skipCanonicalJSONSpace(p.raw, p.pos)
	if p.pos == len(p.raw) {
		return 0
	}
	return p.body[p.pos]
}

func (p *chatBodyScanner) value(depth int, scope chatScanScope) bool {
	if depth > 128 {
		return false
	}
	token := p.peek()
	switch scope {
	case chatRoot, chatMessageObject:
		if token != '{' {
			return false
		}
	case chatMessages:
		if token != '[' {
			return false
		}
		p.messages = true
	case chatContent:
		if token != '"' && token != '[' {
			return false
		}
	}
	start := p.pos
	switch token {
	case '{', '[':
		if !p.container(depth, scope, token) {
			return false
		}
	case '"':
		if !p.quoted() {
			return false
		}
	case 0, 'n':
		return false
	default:
		end, ok := scanCanonicalJSONNumber(p.raw, p.pos)
		if !ok || !json.Valid(p.body[start:end]) {
			return false
		}
		p.pos = end
	}
	if scope == chatContent {
		p.contents[len(p.contents)-1] = p.body[start:p.pos:p.pos]
		p.header = append(p.header, p.body[p.copied:start]...)
		p.header = append(p.header, "null"...)
		p.copied = p.pos
	}
	return true
}

func (p *chatBodyScanner) container(depth int, scope chatScanScope, open byte) bool {
	closeToken := byte(']')
	if open == '{' {
		closeToken = '}'
	}
	p.pos++
	if p.peek() == closeToken {
		p.pos++
		return true
	}
	var seen chatObjectKeys
	for {
		child := chatNested
		if open == '{' {
			if p.peek() != '"' {
				return false
			}
			start := p.pos + 1
			if !p.quoted() {
				return false
			}
			key := p.raw[start : p.pos-1]
			if !seen.add(key) || p.peek() != ':' {
				return false
			}
			p.pos++
			if scope == chatRoot && key == "messages" {
				child = chatMessages
			}
			if scope == chatMessageObject && key == "content" {
				child = chatContent
			}
		} else if scope == chatMessages {
			child = chatMessageObject
			p.contents = append(p.contents, nil)
		}
		if !p.value(depth+1, child) {
			return false
		}
		switch p.peek() {
		case closeToken:
			p.pos++
			return true
		case ',':
			p.pos++
		default:
			return false
		}
	}
}

// Content is omitted from the decoder's buffer, so validate escapes here.
func (p *chatBodyScanner) quoted() bool {
	p.pos++
	for p.pos < len(p.body) {
		p.pos += chatPlainStringRun(p.body[p.pos:])
		if p.pos == len(p.body) {
			return false
		}
		c := p.body[p.pos]
		if c >= utf8.RuneSelf {
			_, size := utf8.DecodeRune(p.body[p.pos:])
			if size == 1 {
				return false
			}
			p.pos += size
			continue
		}
		p.pos++
		if c == '"' {
			return true
		}
		if c != '\\' || p.pos == len(p.body) {
			return false
		}
		esc := p.body[p.pos]
		p.pos++
		switch esc {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		case 'u':
			p.hasUnicodeEscape = true
			if len(p.body)-p.pos < 4 {
				return false
			}
			for _, h := range p.body[p.pos : p.pos+4] {
				if !(h >= '0' && h <= '9' || h >= 'a' && h <= 'f' || h >= 'A' && h <= 'F') {
					return false
				}
			}
			p.pos += 4
		default:
			return false
		}
	}
	return false
}
