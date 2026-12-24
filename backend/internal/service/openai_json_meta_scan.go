package service

import (
	"bytes"
	"strings"

	"github.com/tidwall/gjson"
)

// All slices and strings are borrowed for synchronous use. start includes the
// key for object members. Arrays report the original (unfiltered) index.
type jsonMetaMember struct {
	key                 string
	index, start, value int
	raw                 []byte
}

func jsonMetaQuoteEnd(b []byte, pos int) int {
	for pos < len(b) {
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
			end := jsonMetaQuoteEnd(b, pos+1)
			if end < 0 {
				return -1
			}
			key := b[pos:end]
			if !gjson.ValidBytes(key) {
				return -1
			}
			if visit != nil || probe != nil {
				m.key = parseRawJSONView(key).Str
				if probe != nil {
					probe(m.key)
				}
			}
			pos = skipOpenAIWSJSONSpace(b, end)
			if pos == len(b) || b[pos] != ':' {
				return -1
			}
			pos = skipOpenAIWSJSONSpace(b, pos+1)
		}
		end := jsonMetaEnd(b, pos, depth+1, nil, probe)
		if end < 0 {
			return -1
		}
		if visit != nil {
			m.value, m.raw = pos, b[pos:end]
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
