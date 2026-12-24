package service

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// OpenAIRequestEnvelope borrows an immutable request body. Replace the
// envelope whenever a rewrite returns a different slice.
type OpenAIRequestEnvelope struct {
	bodyPtr                                                                            *byte
	bodyLen                                                                            int
	InputSpan, MessagesSpan, ToolsSpan, MetadataSpan, ClientMetadataSpan               [2]int
	Model, TrimmedModel, ServiceTierNorm, PromptCacheKey, PreviousResponseID           string
	MetadataUserID, ClientMetadataSessionID, ReasoningEffortField, FlatReasoningEffort string
	OutputConfigEffort, ThinkingType, ExplicitRequestedEffort                          string
	ServiceTierErr                                                                     error
	ModelValid, Stream, StreamValid, StoreIsFalse, MessagesPlainTextOnly               bool
	gatewayModelNeedsFallback                                                          bool
	HasInput, HasMessages, HasTools, HasFunctions, HasReasoning, HasReasoningEffort    bool
	HasOutputConfig, HasServiceTier, HasPromptCacheKey, HasPreviousResponseID          bool
	HasConversation, HasMetadata, HasClientMetadata, HasPersistentReasoning            bool
	reasoningPolicyAmbiguous                                                           bool
	policyEfforts                                                                      [3]string
	hasToolEntries, hasResponse, persistentObject, object                              bool
	chat                                                                               chatValidatedIndex
}

func (e *OpenAIRequestEnvelope) MatchesBody(b []byte) bool {
	return e != nil && len(b) == e.bodyLen && len(b) > 0 && unsafe.SliceData(b) == e.bodyPtr
}

func ParseOpenAIRequestEnvelope(body []byte) (*OpenAIRequestEnvelope, bool) {
	p := envelopeJSONCursor(body)
	e := OpenAIRequestEnvelope{bodyPtr: unsafe.SliceData(body), bodyLen: len(body), StreamValid: true}
	e.chat.bodyLen = len(body)
	e.chat.eligible = true
	e.chat.spans = e.chat.inline[:0]
	if !p.value(0, &e, nil, &e.chat) || skipOpenAIWSJSONSpace(p, 0) != len(p) {
		return nil, false
	}
	e.MessagesPlainTextOnly = e.MessagesPlainTextOnly && !e.HasInput
	e.chat.eligible = e.chat.eligible && e.HasMessages
	return &e, true
}

func envelopeSpan(body []byte, v gjson.Result) [2]int {
	if len(v.Raw) == 0 {
		return [2]int{}
	}
	i := v.Index
	if i < 0 || i > len(body)-len(v.Raw) || &body[i] != unsafe.StringData(v.Raw) {
		i = int(uintptr(unsafe.Pointer(unsafe.StringData(v.Raw))) - uintptr(unsafe.Pointer(unsafe.SliceData(body))))
		if i < 0 || i > len(body)-len(v.Raw) {
			return [2]int{}
		}
	}
	return [2]int{i, i + len(v.Raw)}
}

func envelopeScalar(s string) string {
	return strings.Clone(s)
}

func ParseOpenAIRequestEnvelopeValidated(body []byte) *OpenAIRequestEnvelope {
	e, ok := ParseOpenAIRequestEnvelope(body)
	if !ok {
		return &OpenAIRequestEnvelope{}
	}
	return e
}

var envelopeFields = [...]string{"model", "stream", "service_tier", "prompt_cache_key", "previous_response_id", "input", "messages", "tools", "functions", "metadata", "client_metadata", "reasoning", "reasoning_effort", "output_config", "thinking", "store", "conversation", "response"}

// Usage reads the scalar representation, while policy only accepts strings.
func (e *OpenAIRequestEnvelope) readEffort(i int, field gjson.Result) string {
	value := envelopeScalar(strings.TrimSpace(field.String()))
	e.policyEfforts[i] = ""
	if field.Type == gjson.String {
		e.policyEfforts[i] = value
	}
	return value
}

func (e *OpenAIRequestEnvelope) readField(name string, v gjson.Result) {
	span := [2]int{v.Index, v.Index + len(v.Raw)}
	scalar := func(r gjson.Result) string { return envelopeScalar(strings.TrimSpace(r.String())) }
	switch name {
	case "model":
		e.Model = envelopeScalar(v.Str)
		e.ModelValid = v.Type == gjson.String && e.Model != ""
		e.gatewayModelNeedsFallback = e.gatewayModelNeedsFallback || strings.ContainsRune(v.Raw, '\\') || !utf8.ValidString(v.Str)
		e.TrimmedModel = strings.TrimSpace(e.Model)
	case "stream":
		e.Stream = v.Type == gjson.True
		e.StreamValid = e.Stream || v.Type == gjson.False
	case "service_tier":
		e.HasServiceTier = true
		e.ServiceTierNorm, e.ServiceTierErr = ValidateOpenAIServiceTierResult(v)
		e.ServiceTierNorm = envelopeScalar(e.ServiceTierNorm)
	case "prompt_cache_key":
		e.HasPromptCacheKey = true
		e.PromptCacheKey = scalar(v)
	case "previous_response_id":
		e.HasPreviousResponseID = true
		e.PreviousResponseID = scalar(v)
	case "input":
		e.HasInput = true
		e.InputSpan = span
		_, latest, ambiguous := latestInputArrayEffortAndAmbiguity(v, nil)
		e.reasoningPolicyAmbiguous = e.reasoningPolicyAmbiguous || ambiguous
		e.ExplicitRequestedEffort = envelopeScalar(latest)
	case "messages":
		e.HasMessages = true
		e.MessagesSpan = span
	case "tools":
		e.HasTools = true
		e.ToolsSpan = span
		e.hasToolEntries = e.hasToolEntries || v.IsArray() && strings.TrimLeft(v.Raw[1:], " \t\r\n")[0] != ']'
	case "functions":
		e.HasFunctions = true
		e.hasToolEntries = e.hasToolEntries || v.IsArray() && strings.TrimLeft(v.Raw[1:], " \t\r\n")[0] != ']'
	case "metadata":
		e.HasMetadata = true
		e.MetadataSpan = span
		e.MetadataUserID = scalar(v.Get("user_id"))
	case "client_metadata":
		e.HasClientMetadata = true
		e.ClientMetadataSpan = span
		e.ClientMetadataSessionID = scalar(v.Get("session_id"))
	case "reasoning":
		e.HasReasoning = true
		e.ReasoningEffortField = e.readEffort(0, v.Get("effort"))
		if v.IsObject() {
			_, ambiguous := reasoningPolicyObjectEffort(jsonMetaBytes(v.Raw))
			e.reasoningPolicyAmbiguous = e.reasoningPolicyAmbiguous || ambiguous
		}
		p := v.Get("experimental.persistent")
		e.HasPersistentReasoning = p.Exists()
		e.persistentObject = p.IsObject()
	case "reasoning_effort":
		e.HasReasoningEffort = true
		e.FlatReasoningEffort = e.readEffort(1, v)
	case "output_config":
		e.HasOutputConfig = true
		e.OutputConfigEffort = e.readEffort(2, v.Get("effort"))
		if v.IsObject() && jsonMetaHasDuplicateField(jsonMetaBytes(v.Raw), "effort") {
			e.reasoningPolicyAmbiguous = true
		}
	case "thinking":
		e.ThinkingType = scalar(v.Get("type"))
	case "store":
		e.StoreIsFalse = v.Type == gjson.False
	case "conversation":
		e.HasConversation = true
	case "response":
		e.hasResponse = true
	}
}

type openAIEnvelopeKey struct{}

func WithOpenAIRequestEnvelope(ctx context.Context, e *OpenAIRequestEnvelope) context.Context {
	return context.WithValue(ctx, openAIEnvelopeKey{}, e)
}
func OpenAIRequestEnvelopeFor(ctx context.Context, body []byte) *OpenAIRequestEnvelope {
	if ctx != nil {
		if e, _ := ctx.Value(openAIEnvelopeKey{}).(*OpenAIRequestEnvelope); e.MatchesBody(body) {
			return e
		}
	}
	return nil
}

const envelopeGinKey = "openai_request_envelope"

func SetOpenAIRequestEnvelope(c *gin.Context, e *OpenAIRequestEnvelope) {
	c.Set(envelopeGinKey, e)
	if c.Request != nil {
		c.Request = c.Request.WithContext(WithOpenAIRequestEnvelope(c.Request.Context(), e))
	}
}
func OpenAIRequestEnvelopeFromGin(c *gin.Context, body []byte) *OpenAIRequestEnvelope {
	if c == nil {
		return nil
	}
	v, _ := c.Get(envelopeGinKey)
	e, _ := v.(*OpenAIRequestEnvelope)
	if e.MatchesBody(body) {
		return e
	}
	if c.Request != nil {
		return OpenAIRequestEnvelopeFor(c.Request.Context(), body)
	}
	return nil
}

type envelopeJSONCursor []byte

func fastValidJSONBytes(body []byte) bool {
	p := envelopeJSONCursor(body)
	return p.value(0, nil, nil, nil) && skipOpenAIWSJSONSpace(p, 0) == len(p)
}

func (p *envelopeJSONCursor) take(c byte) bool {
	*p = (*p)[skipOpenAIWSJSONSpace(*p, 0):]
	if len(*p) == 0 || (*p)[0] != c {
		return false
	}
	*p = (*p)[1:]
	return true
}

func (p *envelopeJSONCursor) value(depth int, e *OpenAIRequestEnvelope, plain *bool, idx *chatValidatedIndex) bool {
	if idx != nil && depth > 128 {
		idx.eligible = false
	}
	body := *p
	var end byte
	switch {
	case p.take('"'):
		return p.stringBody(idx)
	case p.take('{'):
		end = '}'
	case p.take('['):
		end = ']'
	default:
		// Only delegate unquoted scalars so gjson cannot recurse.
		n := 0
		for n < len(*p) && !isCanonicalJSONDelimiter((*p)[n]) {
			n++
		}
		token := (*p)[:n]
		*p = (*p)[n:]
		if n == 0 || !strings.ContainsRune("-0123456789tfn", rune(token[0])) || !gjson.ValidBytes(token) {
			return false
		}
		if idx != nil && idx.eligible && (token[0] == 'n' || !json.Valid(token)) {
			idx.eligible = false
		}
		return true
	}
	// Match encoding/json's maxNestingDepth of 10,000 to guard against stack exhaustion.
	if depth >= 10000 {
		return false
	}
	var keys chatObjectKeys
	var seen uint32
	var content, escaped, duplicateEffort bool
	if e != nil && end == '}' {
		e.object = true
	}
	for first := true; !p.take(end); first = false {
		if !first && !p.take(',') {
			return false
		}
		var key, name string
		if end == '}' {
			if !p.take('"') {
				return false
			}
			start := *p
			if !p.stringBody(idx) {
				return false
			}
			key = openAIWSPayloadStringView(start[:len(start)-len(*p)-1])
			if idx != nil && idx.eligible && !keys.addForIndex(key) {
				idx.eligible = false
			}
			if !p.take(':') {
				return false
			}
		}
		*p = (*p)[skipOpenAIWSJSONSpace(*p, 0):]
		raw := *p
		if len(raw) == 0 {
			return false
		}
		child := plain
		if e != nil && e.object {
			escaped = escaped || strings.Contains(key, `\`)
			if strings.EqualFold(key, "model") && (key != "model" || seen&1 != 0) {
				e.gatewayModelNeedsFallback = true
			}
			if key == "input" && e.HasInput ||
				key == "reasoning" && e.HasReasoning ||
				key == "reasoning_effort" && e.HasReasoningEffort ||
				key == "output_config" && e.HasOutputConfig {
				duplicateEffort = true
			}
			if i := slices.Index(envelopeFields[:], key); !escaped && i >= 0 && seen&(1<<i) == 0 {
				seen |= 1 << i
				name = key
				if name == "messages" && raw[0] == '[' {
					e.MessagesPlainTextOnly = true
					child = &e.MessagesPlainTextOnly
				}
			}
		}
		// The plain pointer marks the messages subtree even when media
		// has already cleared MessagesPlainTextOnly.
		messageContent := plain != nil && depth == 2 && key == "content"
		if idx != nil && idx.eligible {
			switch {
			case name == "messages" && raw[0] != '[':
				idx.eligible = false
			case plain != nil && depth == 1 && raw[0] != '{':
				idx.eligible = false
			case messageContent:
				content = true
				idx.eligible = raw[0] == '"' || raw[0] == '['
			}
		}
		if plain != nil && *plain {
			// Only flat objects with string or null content qualify.
			switch {
			case depth == 1:
				*plain = raw[0] == '{'
			case key == "content":
				content = true
				*plain = raw[0] == '"' || raw[0] == 'n'
			default:
				*plain = raw[0] != '[' && raw[0] != '{' && !strings.Contains(key, `\`) &&
					key != "audio" && key != "image_url" && key != "type" && key != "output"
			}
		}
		if !p.value(depth+1, nil, child, idx) {
			return false
		}
		if messageContent && idx != nil && idx.eligible {
			start := idx.bodyLen - len(raw)
			idx.record(start, idx.bodyLen-len(*p))
		}
		if name != "" {
			v := gjson.Result{Type: gjson.JSON, Raw: openAIWSPayloadStringView(raw[:len(raw)-len(*p)])}
			if raw[0] != '[' && raw[0] != '{' {
				v = gjson.Parse(v.Raw)
			}
			v.Index = len(body) - len(raw)
			e.readField(name, v)
		}
	}
	if depth == 2 && plain != nil && !content {
		*plain = false
		if idx != nil {
			idx.eligible = false
		}
	}
	if escaped {
		*e = OpenAIRequestEnvelope{bodyPtr: e.bodyPtr, bodyLen: e.bodyLen, StreamValid: true, object: true}
		e.gatewayModelNeedsFallback = true
		root := parseRawJSONView(body)
		for _, name := range envelopeFields {
			if v := root.Get(name); v.Exists() {
				e.readField(name, v)
				if name == "messages" && v.IsArray() {
					sub := envelopeJSONCursor(body[v.Index : v.Index+len(v.Raw)])
					e.MessagesPlainTextOnly = true
					sub.value(1, nil, &e.MessagesPlainTextOnly, nil)
				}
			}
		}
	}
	if e != nil {
		if escaped || duplicateEffort {
			// A missing nested field can be supplied by a later parent.
			e.ExplicitRequestedEffort = explicitRequestedReasoningEffortFromBody(body)
			root := parseRawJSONView(body)
			e.ReasoningEffortField = e.readEffort(0, root.Get("reasoning.effort"))
			e.FlatReasoningEffort = e.readEffort(1, root.Get("reasoning_effort"))
			e.OutputConfigEffort = e.readEffort(2, root.Get("output_config.effort"))
			persistent := root.Get("reasoning.experimental.persistent")
			e.HasPersistentReasoning = persistent.Exists()
			e.persistentObject = persistent.IsObject()
			e.reasoningPolicyAmbiguous = hasAmbiguousReasoningPolicyFields(body)
		} else {
			e.ExplicitRequestedEffort = firstNonEmpty(e.ExplicitRequestedEffort, e.ReasoningEffortField, e.FlatReasoningEffort, e.OutputConfigEffort)
		}
	}
	return true
}

func (p *envelopeJSONCursor) stringBody(idx *chatValidatedIndex) bool {
	for b := *p; len(b) > 0; {
		b = b[chatPlainStringRun(b):]
		if len(b) == 0 {
			return false
		}
		switch c := b[0]; {
		case c >= utf8.RuneSelf:
			for len(b) > 0 && b[0] >= utf8.RuneSelf {
				_, size := utf8.DecodeRune(b)
				if size == 1 && idx != nil {
					// Invalid UTF-8 is still accepted by the envelope.
					idx.eligible = false
				}
				b = b[size:]
			}
		case c == '"':
			*p = b[1:]
			return true
		case c == '\\' && len(b) >= 2 && strings.ContainsRune(`"\/bfnrt`, rune(b[1])):
			b = b[2:]
		case c == '\\' && len(b) >= 6 && b[1] == 'u':
			if _, ok := parseJSONHex4(b[2:6]); !ok {
				return false
			}
			if idx != nil {
				idx.hasUnicodeEscape = true
			}
			b = b[6:]
		default:
			return false
		}
	}
	return false
}
