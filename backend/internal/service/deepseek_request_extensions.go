package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Filter before conversion: for example, a Messages server tool could otherwise
// become an ordinary function with the same name. Keep the input for failover.
func filterDeepSeekRequest(body []byte, account *Account) []byte {
	body, hasResponse := filterDeepSeekObjectFields(body, account, true)
	if !hasResponse {
		return body
	}
	return filterDeepSeekEnvelope(body, account, "response", true)
}

func filterDeepSeekRequestObject(body []byte, account *Account, omitEmptyTools bool) []byte {
	body, _ = filterDeepSeekObjectFields(body, account, omitEmptyTools)
	return body
}

const maxDeepSeekNamespaceDepth = 32

// Each active array needs just one item's state. Its discriminator can
// follow its child tools, and duplicate fields contribute independently.
type deepSeekScanArray struct {
	depth                      int
	kind                       deepSeekScanKind
	possible                   bool
	inItem, eligible, children bool
}

type deepSeekScanKind uint8

const (
	deepSeekMessages deepSeekScanKind = iota + 1
	deepSeekInput
	deepSeekTools
)

// Only a complete, unambiguous walk can rule out a rewrite. Keep all
// mutation and protocol-specific decisions in the gjson/sjson path.
func scanDeepSeekObjectFast(body []byte, deepseek, catalogsOnly bool) (skip, hasResponse bool) {
	start := skipOpenAIWSJSONSpace(body, 0)
	if start == len(body) || body[start] != '{' {
		return false, false
	}
	skip = true
	// An optional history array followed by tools levels 0 through the cutoff.
	var arrays [maxDeepSeekNamespaceDepth + 2]deepSeekScanArray
	stack := arrays[:0]
	enter := func(m jsonMetaMember, open byte) bool {
		if !skip || deepseek || m.escapedKey {
			return false
		}
		var next deepSeekScanArray
		if len(stack) == 0 {
			if open != '[' {
				return false
			}
			switch {
			case strings.EqualFold(m.key, "tools"):
				next.kind = deepSeekTools
			case strings.EqualFold(m.key, "messages"):
				next.kind = deepSeekMessages
			case strings.EqualFold(m.key, "input"):
				next.kind = deepSeekInput
			default:
				return false
			}
		} else {
			a := &stack[len(stack)-1]
			if a.possible {
				return false
			}
			if !a.inItem {
				if open != '{' {
					return false
				}
				a.inItem, a.eligible, a.children = true, false, false
				return true
			}
			if open != '[' || a.children {
				return false
			}
			if !strings.EqualFold(m.key, "tools") && !(a.kind == deepSeekTools && strings.EqualFold(m.key, "children")) {
				return false
			}
			next.kind = deepSeekTools
			if a.kind == deepSeekTools {
				next.depth = a.depth + 1
				next.possible = next.depth >= maxDeepSeekNamespaceDepth
			}
		}
		stack = append(stack, next)
		return true
	}
	after := func(m jsonMetaMember, entered bool) {
		if entered {
			a := &stack[len(stack)-1]
			if m.raw[0] == '{' {
				a.possible = a.possible || a.eligible && a.children
				a.inItem = false
				return
			}
			// The marker must occur in this array, even for escaped keys or
			// excessive depth. Ordinary histories need no second scan.
			possible := a.possible && mayContainDeepSeekTool(openAIWSPayloadStringView(m.raw))
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				skip = !possible
			} else if possible {
				stack[len(stack)-1].children = true
			}
			return
		}
		if len(stack) == 0 {
			if !skip {
				return
			}
			switch {
			case m.escapedKey:
				skip = false
			case !catalogsOnly && strings.EqualFold(m.key, "response"):
				hasResponse = hasResponse || m.raw[0] == '{'
			case !catalogsOnly && (strings.EqualFold(m.key, "title") || strings.EqualFold(m.key, "safety_check")):
				skip = deepseek && m.raw[0] == '{'
			}
			return
		}
		a := &stack[len(stack)-1]
		if !a.inItem || a.possible {
			return
		}
		switch {
		case m.escapedKey:
			a.possible = true
		case a.kind == deepSeekMessages && strings.EqualFold(m.key, "role"):
			a.eligible = a.eligible || bytes.IndexByte(m.raw, '\\') >= 0 || string(m.raw) == `"system"`
		case a.kind == deepSeekInput && strings.EqualFold(m.key, "type"):
			a.eligible = a.eligible || bytes.IndexByte(m.raw, '\\') >= 0 ||
				string(m.raw) == `"additional_tools"` || string(m.raw) == `"tool_search_output"`
		case a.kind == deepSeekTools && strings.EqualFold(m.key, "type"):
			a.possible = bytes.IndexByte(m.raw, '\\') >= 0 || apicompat.IsDeepSeekWebTool(parseRawJSONView(m.raw).Str)
			a.eligible = a.eligible || string(m.raw) == `"namespace"`
		}
	}
	end := scanJSONMetaEnd(body, start, 0, nil, nil, &jsonMetaStream{enter: enter, after: after})
	if end < 0 || !skip || skipOpenAIWSJSONSpace(body, end) != len(body) {
		return false, false
	}
	return true, hasResponse
}

// Reuse the top-level traversal so ordinary requests need no envelope search.
func filterDeepSeekObjectFields(body []byte, account *Account, omitEmptyTools bool) ([]byte, bool) {
	hasResponse := false
	deepseek := account != nil && account.Platform == PlatformDeepseek
	if skip, response := scanDeepSeekObjectFast(body, deepseek, false); skip {
		return body, response
	}
	body = filterDeepSeekCatalogs(body, deepseek, omitEmptyTools)
	parseRawJSONView(body).ForEach(func(key, value gjson.Result) bool {
		switch strings.ToLower(key.String()) {
		case "response":
			hasResponse = hasResponse || value.IsObject()
		case "title", "safety_check":
			if !deepseek || !value.IsObject() {
				body, _ = sjson.DeleteBytes(body, key.String())
			}
		}
		return true
	})
	return body, hasResponse
}

func filterDeepSeekCatalogs(body []byte, deepseek, omitEmptyTools bool) []byte {
	if deepseek {
		return body
	}
	if skip, _ := scanDeepSeekObjectFast(body, false, true); skip || !mayContainDeepSeekTool(openAIWSPayloadStringView(body)) {
		return body
	}
	root := parseRawJSONView(body)
	body = stripTopLevelDeepSeekTools(body, root, omitEmptyTools)
	root.ForEach(func(key, value gjson.Result) bool {
		field := key.String()
		switch strings.ToLower(field) {
		case "messages":
			if value.IsArray() && mayContainDeepSeekTool(value.Raw) {
				body = stripDeepSeekSystemTools(body, field, value)
			}
		case "input":
			// Codex can declare tools inside input as well as at the top level.
			if value.IsArray() && mayContainDeepSeekTool(value.Raw) {
				value.ForEach(func(i, item gjson.Result) bool {
					if !item.IsObject() || !mayContainDeepSeekTool(item.Raw) {
						return true
					}
					var typ, tools gjson.Result
					var toolsKey string
					item.ForEach(func(k, v gjson.Result) bool {
						switch strings.ToLower(k.String()) {
						case "type":
							typ = v
						case "tools":
							toolsKey, tools = k.String(), v
						}
						return true
					})
					switch typ.String() {
					case "additional_tools", "tool_search_output":
						if toolsKey != "" {
							body, _ = stripDeepSeekToolsAtDepth(body, field+"."+strconv.FormatInt(i.Int(), 10)+"."+toolsKey, tools, false, 0)
						}
					}
					return true
				})
			}
		}
		return true
	})
	return body
}

// Replace each tools array at its original offset before making other
// edits. A path write to a duplicate would expose tools that image
// admission never saw. Only a sole declaration may be removed entirely.
func stripTopLevelDeepSeekTools(body []byte, root gjson.Result, omitEmpty bool) []byte {
	var edits []jsonSpanEdit
	var emptyKey string
	count := 0
	root.ForEach(func(key, tools gjson.Result) bool {
		if !strings.EqualFold(key.String(), "tools") {
			return true
		}
		count++
		if !tools.IsArray() || !mayContainDeepSeekTool(tools.Raw) {
			return true
		}
		kept, changed := filterDeepSeekToolEntries(tools, 0)
		if !changed {
			return true
		}
		if len(kept) == 0 {
			emptyKey = key.String()
		}
		raw, err := json.Marshal(kept)
		if err != nil {
			return true
		}
		if edit, ok := newJSONSpanEdit(tools, string(raw)); ok {
			edits = append(edits, edit)
		}
		return true
	})
	if omitEmpty && count == 1 && emptyKey != "" {
		updated, _ := sjson.DeleteBytes(body, emptyKey)
		return updated
	}
	if updated, ok := applyJSONSpanEdits(body, edits); ok {
		return updated
	}
	return body
}

func supportsDeepSeekFileIDs(account *Account) bool {
	if account == nil {
		return false
	}
	return account.Platform == PlatformDeepseek || isDeepseekOfficialHost(account.GetOpenAIBaseURL())
}

func stripDeepSeekSystemTools(body []byte, path string, messages gjson.Result) []byte {
	// Collect edits from the original array so removing a tools-only message
	// cannot shift the index of another system message.
	items := messages.Array()
	changed := false
	for i, msg := range items {
		if !mayContainDeepSeekTool(msg.Raw) {
			continue
		}
		var role, content, tools gjson.Result
		var toolsKey string
		msg.ForEach(func(k, v gjson.Result) bool {
			switch strings.ToLower(k.String()) {
			case "role":
				role = v
			case "content":
				content = v
			case "tools":
				toolsKey, tools = k.String(), v
			}
			return true
		})
		if role.String() != "system" || !tools.IsArray() || !mayContainDeepSeekTool(tools.Raw) {
			continue
		}
		raw := []byte(msg.Raw)
		filtered, _ := stripDeepSeekToolsAtDepth(raw, toolsKey, tools, true, 0)
		if bytes.Equal(raw, filtered) {
			continue
		}
		changed = true
		emptyContent := content.Type == gjson.Null || content.Raw == `""` || (content.IsArray() && !content.Get("0").Exists())
		if emptyContent && !gjson.GetBytes(filtered, toolsKey).Exists() {
			items[i].Raw = ""
		} else {
			items[i].Raw = string(filtered)
		}
	}
	if !changed {
		return body
	}
	kept := make([]json.RawMessage, 0, len(items))
	for _, msg := range items {
		if msg.Raw != "" {
			kept = append(kept, json.RawMessage(msg.Raw))
		}
	}
	body, _ = sjson.SetBytes(body, path, kept)
	return body
}

func mayContainDeepSeekTool(raw string) bool {
	return strings.Contains(raw, "deepseek_") || strings.Contains(raw, `\u`)
}

func stripDeepSeekToolsAtDepth(body []byte, path string, tools gjson.Result, omitEmpty bool, depth int) ([]byte, int) {
	if !tools.IsArray() || !mayContainDeepSeekTool(tools.Raw) {
		return body, int(tools.Get("#").Int())
	}
	if depth >= maxDeepSeekNamespaceDepth {
		return stripDeepSeekDecodedTools(body, path, tools, omitEmpty)
	}
	kept, changed := filterDeepSeekToolEntries(tools, depth)
	if !changed {
		return body, len(kept)
	}
	if body == nil {
		return []byte("[]"), len(kept) // deepSeekToolKinds only needs a change marker.
	}
	if len(kept) == 0 && omitEmpty {
		body, _ = sjson.DeleteBytes(body, path)
	} else if len(kept) == 0 {
		body, _ = sjson.SetRawBytes(body, path, []byte("[]"))
	} else {
		body, _ = sjson.SetBytes(body, path, kept)
	}
	return body, len(kept)
}

func filterDeepSeekToolEntries(tools gjson.Result, depth int) ([]json.RawMessage, bool) {
	kept := make([]json.RawMessage, 0)
	changed := false
	tools.ForEach(func(_, tool gjson.Result) bool {
		typ := tool.Get("type").String()
		if typ == "" && tool.IsObject() && mayContainDeepSeekTool(tool.Raw) {
			// encoding/json also matches case-insensitive DTO field names.
			tool.ForEach(func(key, value gjson.Result) bool {
				if strings.EqualFold(key.String(), "type") {
					typ = value.String()
				}
				return true
			})
		}
		if apicompat.IsDeepSeekWebTool(typ) {
			changed = true
			return true
		}
		raw := json.RawMessage(tool.Raw)
		if typ == "namespace" && tool.IsObject() {
			filtered := []byte(raw)
			children := 0
			tool.ForEach(func(key, value gjson.Result) bool {
				switch strings.ToLower(key.String()) {
				case "tools", "children":
					var remaining int
					filtered, remaining = stripDeepSeekToolsAtDepth(filtered, key.String(), value, false, depth+1)
					children += remaining
				}
				return true
			})
			if !bytes.Equal(filtered, raw) {
				changed = true
				if children == 0 {
					return true
				}
				raw = filtered
			}
		}
		kept = append(kept, raw)
		return true
	})
	return kept, changed
}

// Decode the remaining subtree once to bound repeated parsing and copying
// at extreme namespace depths. Keep numeric literals intact.
func stripDeepSeekDecodedTools(body []byte, path string, tools gjson.Result, omitEmpty bool) ([]byte, int) {
	dec := json.NewDecoder(strings.NewReader(tools.Raw))
	dec.UseNumber()
	value, err := readDeepSeekValue(dec, 0)
	arr, ok := value.([]any)
	if err != nil || !ok {
		return body, int(tools.Get("#").Int())
	}
	kept, changed := stripDeepSeekToolArray(arr)
	if !changed {
		return body, len(arr)
	}
	if body == nil {
		return []byte("[]"), len(kept)
	}
	if len(kept) == 0 && omitEmpty {
		body, _ = sjson.DeleteBytes(body, path)
		return body, 0
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := writeDeepSeekValue(&buf, enc, kept); err != nil {
		return body, len(arr)
	}
	body, _ = sjson.SetRawBytes(body, path, buf.Bytes())
	return body, len(kept)
}

// Keep repeated keys in wire order, including case variants. Maps lose
// duplicates and cannot reproduce the shallow tool type lookup.
type deepSeekMember struct {
	key   string
	value any
}

func readDeepSeekValue(dec *json.Decoder, depth int) (any, error) {
	// Token does not enforce the nesting limit that Decode applies.
	if depth > 10000 {
		return nil, errors.New("excessive JSON nesting")
	}
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		var object []deepSeekMember
		for dec.More() {
			name, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := name.(string)
			if !ok {
				return nil, errors.New("invalid JSON object key")
			}
			value, err := readDeepSeekValue(dec, depth+1)
			if err != nil {
				return nil, err
			}
			object = append(object, deepSeekMember{key, value})
		}
		_, err = dec.Token()
		return object, err
	case json.Delim('['):
		var array []any
		for dec.More() {
			value, err := readDeepSeekValue(dec, depth+1)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		_, err = dec.Token()
		return array, err
	default:
		return token, nil
	}
}

// Write nested members into one buffer. Calling MarshalJSON recursively
// would re-encode the entire subtree for every enclosing namespace.
func writeDeepSeekValue(buf *bytes.Buffer, enc *json.Encoder, value any) error {
	switch v := value.(type) {
	case []deepSeekMember:
		buf.WriteByte('{')
		for i, member := range v {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeDeepSeekValue(buf, enc, member.key); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := writeDeepSeekValue(buf, enc, member.value); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeDeepSeekValue(buf, enc, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	default:
		if err := enc.Encode(v); err != nil {
			return err
		}
		buf.Truncate(buf.Len() - 1) // Encoder appends a newline.
	}
	return nil
}

func deepSeekOrderedToolType(tool []deepSeekMember) string {
	var folded string
	exact := false
	for _, member := range tool {
		if strings.EqualFold(member.key, "type") {
			folded, _ = member.value.(string)
			if member.key == "type" && !exact {
				exact = true
				if folded != "" {
					return folded
				}
			}
		}
	}
	return folded
}

func stripDeepSeekToolArray(arr []any) ([]any, bool) {
	kept := arr[:0]
	changed := false
	for _, item := range arr {
		tool, _ := item.([]deepSeekMember)
		typ := deepSeekOrderedToolType(tool)
		if apicompat.IsDeepSeekWebTool(typ) {
			changed = true
			continue
		}
		if typ == "namespace" {
			children, edited := 0, false
			for i, member := range tool {
				if !strings.EqualFold(member.key, "tools") && !strings.EqualFold(member.key, "children") {
					continue
				}
				if nested, ok := member.value.([]any); ok {
					filtered, removed := stripDeepSeekToolArray(nested)
					children += len(filtered)
					if removed {
						tool[i].value = filtered
						edited = true
					}
				}
			}
			changed = changed || edited
			if edited && children == 0 {
				continue
			}
		}
		kept = append(kept, item)
	}
	return kept, changed
}

func filterDeepSeekFrameEnvelope(body []byte, account *Account, field string) []byte {
	return filterDeepSeekEnvelope(body, account, field, false)
}

// Search for quotes once across long text. The first escaped letter of
// response or session must start within the literal key's width.
func mayHaveDeepSeekEnvelope(body []byte, field string) bool {
	quoted := []byte(`"` + field + `"`)
	for len(body) >= len(quoted) {
		i := bytes.IndexByte(body, '"')
		if i < 0 {
			break
		}
		body = body[i:]
		prefix := body[:min(len(body), len(field)+6)]
		if bytes.HasPrefix(body, quoted) ||
			(bytes.Contains(prefix, []byte(`\u00`)) && JSONMayEscapePlainASCII(prefix)) {
			return true
		}
		body = body[1:]
	}
	return false
}

func filterDeepSeekEnvelope(body []byte, account *Account, field string, omitEmptyTools bool) []byte {
	if innerRaw := jsonMetaField(body, field); len(innerRaw) > 0 && innerRaw[0] == '{' {
		if skip, _ := scanDeepSeekObjectFast(innerRaw, account != nil && account.Platform == PlatformDeepseek, false); skip {
			return body
		}
	}
	if !mayHaveDeepSeekEnvelope(body, field) {
		return body
	}
	inner := gjson.GetBytes(body, field)
	if !inner.IsObject() {
		return body
	}
	raw := []byte(inner.Raw)
	filtered := filterDeepSeekRequestObject(raw, account, omitEmptyTools)
	if bytes.Equal(raw, filtered) {
		return body
	}
	body, _ = sjson.SetRawBytes(body, field, filtered)
	return body
}

type deepSeekFrozenCatalogKey struct{}

var (
	errDeepSeekChatWebTools  = errors.New("DeepSeek web tools and signed web history require native Chat Completions for this upstream")
	errDeepSeekLiteCatalog   = errors.New("legacy messages with a mixed DeepSeek tool catalog are unsupported in Responses Lite; use native Responses input")
	errDeepSeekFrozenCatalog = errors.New("protected recovery does not support rewriting a DeepSeek tool catalog; use the native protocol")
)

func hasDeepSeekCatalog(body []byte) bool {
	if skip, hasResponse := scanDeepSeekObjectFast(body, false, false); skip && !hasResponse {
		return false
	}
	if !mayContainDeepSeekTool(openAIWSPayloadStringView(body)) {
		return false
	}
	if !bytes.Equal(body, filterDeepSeekCatalogs(body, false, false)) {
		return true
	}
	if raw := jsonMetaField(body, "response"); len(raw) > 0 && raw[0] == '{' {
		return !bytes.Equal(raw, filterDeepSeekCatalogs(raw, false, false))
	}
	return false
}

// OpenAI web_search_call and Anthropic thinking signatures are ordinary history.
// Match DeepSeek's provider fields only on the corresponding server-tool items.
func deepSeekChatWebHistory(body []byte) bool {
	for _, item := range gjson.GetBytes(body, "input").Array() {
		if item.Get("type").Str == "web_search_call" && (item.Get("kind").Exists() || item.Get("signature").Exists() || item.Get("page").Exists()) {
			return true
		}
	}
	for _, msg := range gjson.GetBytes(body, "messages").Array() {
		for _, block := range msg.Get("content").Array() {
			switch block.Get("type").Str {
			case "server_tool_use":
				if apicompat.IsDeepSeekWebTool(block.Get("name").Str) {
					return true
				}
			case "web_search_tool_result", "web_fetch_tool_result":
				if block.Get("kind").Exists() || block.Get("signature").Exists() {
					return true
				}
			}
		}
	}
	return false
}

func (s *OpenAIGatewayService) checkDeepSeekChatBridge(ctx context.Context, c *gin.Context, account *Account, body []byte, inbound, defaultModel string) error {
	if !supportsDeepSeekFileIDs(account) || !hasDeepSeekCatalog(body) && !deepSeekChatWebHistory(body) {
		return nil
	}
	if s.resolveUpstreamProtocolFor(ctx, account, inbound, upstreamRoutingModel(account, body, defaultModel)) == APIProtocolChatCompletions ||
		inbound == APIProtocolResponses && (shouldForwardDeepSeekResponsesLiteViaChatCompletions(account, body) || isOpenAINativeCompactionV2(c) && shouldForwardDeepSeekResponsesCompactViaChatCompletions(account, body)) {
		return errDeepSeekChatWebTools
	}
	return nil
}

type deepSeekCatalogKinds struct{ provider, other bool }

func deepSeekToolKinds(tools gjson.Result) deepSeekCatalogKinds {
	if !tools.IsArray() {
		return deepSeekCatalogKinds{}
	}
	total := int(tools.Get("#").Int())
	if !mayContainDeepSeekTool(tools.Raw) {
		return deepSeekCatalogKinds{other: total > 0}
	}
	filtered, remaining := stripDeepSeekToolsAtDepth(nil, "tools", tools, false, 0)
	return deepSeekCatalogKinds{provider: filtered != nil, other: remaining > 0}
}

func checkDeepSeekCatalog(body []byte, inherited deepSeekCatalogKinds, lite, protected, frozen bool) error {
	if !lite && !protected {
		return nil
	}
	root := parseRawJSONView(body)
	tools := root.Get("tools")
	if !tools.Exists() {
		tools = root.Get("response.tools")
	}
	if tools.Exists() {
		inherited = deepSeekToolKinds(tools)
	}
	provider := inherited.provider || hasDeepSeekCatalog(body)
	if protected && (provider || frozen) {
		return errDeepSeekFrozenCatalog
	}
	if lite && provider && (inherited.other || root.Get("functions.0").Exists()) && root.Get("messages.0").Exists() && root.Get("input").Type == gjson.Null {
		return errDeepSeekLiteCatalog
	}
	return nil
}

func deepSeekWSCatalogError(body []byte, inherited deepSeekCatalogKinds, protected, frozen bool) error {
	if err := checkDeepSeekCatalog(body, inherited, isOpenAIResponsesLiteWebSocketPayload(body), protected, frozen); err != nil {
		return NewOpenAIWSClientCloseError(coderws.StatusPolicyViolation, err.Error(), err)
	}
	return nil
}
