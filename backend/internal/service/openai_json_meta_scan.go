package service

import (
	"bytes"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
)

// All slices and strings are borrowed for synchronous use. start includes the
// key for object members. Arrays report the original (unfiltered) index.
type jsonMetaMember struct {
	key                 string
	index, start, value int
	raw                 []byte
	escapedKey          bool
}

func jsonMetaQuoteEnd(b []byte, pos int) int {
	for pos < len(b) {
		pos += chatPlainStringRun(b[pos:])
		if pos < len(b) && b[pos] == '"' {
			return pos + 1
		}
		// The plain run also stops on control and high bytes. Values only
		// require escape validation here, including on the non-ASCII path.
		hit := bytes.IndexByte(b[pos:], '"')
		if hit < 0 {
			break
		}
		quote := pos + hit
		// Limit each escape search to the next quote, even for long strings
		// containing many escaped quotes or backslashes.
		for pos < quote {
			gap := bytes.IndexByte(b[pos:quote], '\\')
			if gap < 0 {
				return quote + 1
			}
			pos += gap + 1
			switch b[pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				pos++
			case 'u':
				if quote-pos < 5 {
					return -1
				}
				if _, ok := parseJSONHex4(b[pos+1 : pos+5]); !ok {
					return -1
				}
				pos += 5
			default:
				return -1
			}
		}
		if pos == quote {
			return quote + 1
		}
	}
	return -1
}

// Only unescaped ASCII keys can bypass gjson validation. Keep scanning past
// non-ASCII bytes so an escape later in the key still triggers decoding.
func jsonMetaKeyEnd(b []byte, start int) (end int, escaped bool) {
	plain := true
	i := start + 1
	for ; i < len(b); i++ {
		c := b[i]
		if c == '"' || c == '\\' {
			break
		}
		if c < 0x20 || c >= 0x80 {
			plain = false
		}
	}
	if i == len(b) {
		return -1, false
	}
	escaped = b[i] == '\\'
	end = i + 1
	if escaped || !plain {
		end = jsonMetaQuoteEnd(b, start+1)
		if end < 0 || !gjson.ValidBytes(b[start:end]) {
			return -1, false
		}
	}
	return end, escaped
}

// enter selects containers whose children need callbacks. after receives the
// completed member and whether its children were visited. Unselected subtrees
// are still structurally validated. Stream callbacks must check escapedKey
// before reading key, since a stream alone does not decode escaped names.
type jsonMetaStream struct {
	enter func(m jsonMetaMember, open byte) bool
	after func(m jsonMetaMember, entered bool)
}

// Check structure and string escapes without decoding string values.
// Keys must decode unambiguously before a negative is trusted.
func walkJSONMeta(b []byte, visit func(jsonMetaMember)) bool {
	i := skipOpenAIWSJSONSpace(b, 0)
	if i == len(b) || (b[i] != '{' && b[i] != '[') {
		return false
	}
	end := jsonMetaEnd(b, i, 0, visit, nil)
	return end > 0 && skipOpenAIWSJSONSpace(b, end) == len(b)
}

// A recursive key probe sees every occurrence, including keys inside duplicate
// histories. The member visitor only receives immediate children.
func jsonMetaEnd(b []byte, pos, depth int, visit func(jsonMetaMember), probe func(string)) int {
	return scanJSONMetaEnd(b, pos, depth, visit, probe, nil)
}

func scanJSONMetaEnd(b []byte, pos, depth int, visit func(jsonMetaMember), probe func(string), stream *jsonMetaStream) int {
	if pos >= len(b) {
		return -1
	}
	switch b[pos] {
	case '"':
		return jsonMetaQuoteEnd(b, pos+1)
	case '{', '[':
	default:
		end := pos
		for end < len(b) && !isCanonicalJSONDelimiter(b[end]) {
			end++
		}
		if end == pos || !strings.ContainsRune("-0123456789tfn", rune(b[pos])) || !gjson.ValidBytes(b[pos:end]) {
			return -1
		}
		return end
	}
	if depth >= 10000 {
		return -1
	}
	closeByte := byte(']')
	if b[pos] == '{' {
		closeByte = '}'
	}
	pos = skipOpenAIWSJSONSpace(b, pos+1)
	if pos < len(b) && b[pos] == closeByte {
		return pos + 1
	}
	for idx := 0; pos < len(b); idx++ {
		m := jsonMetaMember{start: pos, index: idx}
		if closeByte == '}' {
			if b[pos] != '"' {
				return -1
			}
			end, escaped := jsonMetaKeyEnd(b, pos)
			if end < 0 {
				return -1
			}
			m.escapedKey = escaped
			if escaped {
				if visit != nil || probe != nil {
					m.key = parseRawJSONView(b[pos:end]).Str
				}
			} else if visit != nil || probe != nil || stream != nil {
				m.key = openAIWSPayloadStringView(b[pos+1 : end-1])
			}
			if probe != nil {
				probe(m.key)
			}
			pos = skipOpenAIWSJSONSpace(b, end)
			if pos == len(b) || b[pos] != ':' {
				return -1
			}
			pos = skipOpenAIWSJSONSpace(b, pos+1)
		}
		m.value = pos
		var child *jsonMetaStream
		if stream != nil && pos < len(b) && (b[pos] == '{' || b[pos] == '[') && stream.enter(m, b[pos]) {
			child = stream
		}
		end := scanJSONMetaEnd(b, pos, depth+1, nil, probe, child)
		if end < 0 {
			return -1
		}
		m.raw = b[pos:end]
		if stream != nil {
			stream.after(m, child != nil)
		} else if visit != nil {
			visit(m)
		}
		pos = skipOpenAIWSJSONSpace(b, end)
		if pos == len(b) {
			return -1
		}
		if b[pos] == closeByte {
			return pos + 1
		}
		if b[pos] != ',' {
			return -1
		}
		pos = skipOpenAIWSJSONSpace(b, pos+1)
	}
	return -1
}

// Exact first-match semantics for gjson paths. A missing nested field
// permits a later duplicate parent to supply it.
func jsonMetaField(body []byte, path string) []byte {
	name, child, nested := strings.Cut(path, ".")
	var found []byte
	if walkJSONMeta(body, func(m jsonMetaMember) {
		if found == nil && m.key == name {
			found = m.raw
			if nested {
				found = jsonMetaField(found, child)
			}
		}
	}) {
		return found
	}
	if v := parseRawJSONView(body).Get(path); v.Exists() {
		return []byte(v.Raw)
	}
	return nil
}

func jsonMetaHasDuplicateField(body []byte, key string) bool {
	count := 0
	valid := walkJSONMeta(body, func(member jsonMetaMember) {
		if member.key == key {
			count++
		}
	})
	return valid && count > 1
}

func jsonMetaBytes(raw string) []byte {
	if len(raw) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(raw), len(raw))
}

func hasAmbiguousReasoningObject(raw []byte) bool {
	_, ambiguous := reasoningPolicyObjectEffort(raw)
	return ambiguous
}

func reasoningPolicyObjectEffort(raw []byte) (string, bool) {
	effortCount := 0
	experimentalCount := 0
	var effort string
	var experimental []byte
	valid := walkJSONMeta(raw, func(member jsonMetaMember) {
		switch member.key {
		case "effort":
			effortCount++
			if effortCount == 1 {
				effort = strings.TrimSpace(parseRawJSONView(member.raw).Str)
			}
		case "experimental":
			experimentalCount++
			if experimentalCount == 1 {
				experimental = member.raw
			}
		}
	})
	ambiguous := len(raw) > 0 && raw[0] == '{' && (!valid || effortCount > 1 || experimentalCount > 1)
	if len(experimental) > 0 && jsonMetaHasDuplicateField(experimental, "persistent") {
		ambiguous = true
	}
	return effort, ambiguous
}

func hasAmbiguousResponsesInputEffort(raw []byte) bool {
	_, _, ambiguous := latestInputArrayEffortRaw(raw, nil)
	return ambiguous
}

func latestInputArrayEffortAndAmbiguity(input gjson.Result, accept func(string) bool) (int, string, bool) {
	if !input.IsArray() {
		return -1, "", false
	}
	return latestInputArrayEffortRaw(jsonMetaBytes(input.Raw), accept)
}

func latestInputArrayEffortRaw(raw []byte, accept func(string) bool) (int, string, bool) {
	if len(raw) == 0 || (raw[0] != '[' && raw[0] != '{') {
		return -1, "", false
	}
	last, effort := -1, ""
	ambiguous := false
	scanItem := func(item jsonMetaMember, selectEffort bool) bool {
		if len(item.raw) == 0 || item.raw[0] != '{' {
			return true
		}
		typeCount, reasoningCount := 0, 0
		configurationUpdate := false
		itemEffort := ""
		nestedAmbiguous := false
		validItem := walkJSONMeta(item.raw, func(member jsonMetaMember) {
			switch member.key {
			case "type":
				typeCount++
				value := parseRawJSONView(member.raw).Str
				configurationUpdate = configurationUpdate || value == responsesConfigurationUpdate
			case "reasoning":
				reasoningCount++
				value, objectAmbiguous := reasoningPolicyObjectEffort(member.raw)
				if reasoningCount == 1 {
					itemEffort = value
				}
				nestedAmbiguous = nestedAmbiguous || objectAmbiguous
			}
		})
		if !validItem {
			return false
		}
		if !configurationUpdate {
			return true
		}
		if typeCount > 1 || reasoningCount > 1 {
			ambiguous = true
		}
		if nestedAmbiguous {
			ambiguous = true
		}
		if selectEffort && itemEffort != "" && (accept == nil || accept(itemEffort)) {
			last, effort = item.index, itemEffort
		}
		return true
	}
	if raw[0] == '{' {
		if !scanItem(jsonMetaMember{index: 0, raw: raw}, false) {
			return -1, "", false
		}
		return -1, "", ambiguous
	}
	itemsValid := true
	valid := walkJSONMeta(raw, func(item jsonMetaMember) {
		if itemsValid && !scanItem(item, true) {
			itemsValid = false
		}
	})
	return last, effort, valid && itemsValid && ambiguous
}

func hasAmbiguousReasoningPolicyFields(body []byte) bool {
	var seen uint8
	ambiguous := false
	valid := walkJSONMeta(body, func(member jsonMetaMember) {
		if ambiguous {
			return
		}
		var bit uint8
		switch member.key {
		case "reasoning":
			bit = 1
			ambiguous = hasAmbiguousReasoningObject(member.raw)
		case "reasoning_effort":
			bit = 2
		case "output_config":
			bit = 4
			ambiguous = jsonMetaHasDuplicateField(member.raw, "effort")
		case "input":
			bit = 8
			ambiguous = hasAmbiguousResponsesInputEffort(member.raw)
		}
		ambiguous = ambiguous || bit != 0 && seen&bit != 0
		seen |= bit
	})
	return valid && ambiguous
}
