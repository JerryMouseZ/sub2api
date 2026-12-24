package apicompat

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math/bits"
	"unicode/utf8"
)

func chatTextSpecial(w uint64) uint64 {
	return rawStringSpecial(w) | ((w ^ ('<' * chatOnes)) - chatOnes) |
		((w ^ ('>' * chatOnes)) - chatOnes) | ((w ^ ('&' * chatOnes)) - chatOnes)
}

// chatTextToken accepts one string prefix only when decoding and re-marshaling
// would preserve the bytes inside it (apart from raw HTML characters). We never
// copy arbitrary JSON into the wire format. Fall back for noncanonical escapes,
// malformed text and surrogate pairs so encoding/json remains authoritative.
func chatTextToken(src []byte) (token []byte, html bool) {
	if len(src) < 2 || src[0] != '"' {
		return nil, false
	}
	for i := 1; i < len(src); i++ {
		for len(src)-i >= 32 {
			block := src[i:][:32]
			mask := chatTextSpecial(binary.LittleEndian.Uint64(block)) |
				chatTextSpecial(binary.LittleEndian.Uint64(block[8:])) |
				chatTextSpecial(binary.LittleEndian.Uint64(block[16:])) |
				chatTextSpecial(binary.LittleEndian.Uint64(block[24:]))
			if mask&chatHigh != 0 {
				break
			}
			i += 32
		}
		if len(src)-i == 0 {
			break
		}
		if len(src)-i >= 8 {
			mask := chatTextSpecial(binary.LittleEndian.Uint64(src[i:]))
			n := bits.TrailingZeros64(mask&chatHigh) / 8
			if n == 8 {
				i += 7
				continue
			}
			i += n
		}
		switch c := src[i]; c {
		case '"':
			return src[:i+1], html
		case '<', '>', '&':
			html = true
		case '\\':
			i++
			if i >= len(src) {
				return nil, false
			}
			switch src[i] {
			case '"', '\\', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if i+4 >= len(src) {
					return nil, false
				}
				switch string(src[i+1 : i+5]) {
				case "003c", "003e", "0026", "2028", "2029":
					i += 4
				default:
					return nil, false
				}
			default:
				return nil, false
			}
		default:
			if c < 0x20 {
				return nil, false
			}
			if c >= utf8.RuneSelf {
				r, size := utf8.DecodeRune(src[i:])
				if size == 1 {
					return nil, false
				}
				html = html || r == 0x2028 || r == 0x2029
				i += size - 1
			}
		}
	}
	return nil, false
}

func appendChatTextToken(dst, token []byte, html bool) []byte {
	if !html {
		return append(dst, token...)
	}
	// Preserve the same escaping as json.Marshal, even on raw HTML in code.
	b := bytes.NewBuffer(dst)
	json.HTMLEscape(b, token)
	return b.Bytes()
}

func trimChatSpace(v []byte) []byte { return bytes.TrimLeft(v, " \t\r\n") }

// Accept exactly {"type":"text","text":...} in either field order. Any
// extra key (including a cache directive), duplicate, extension or non-text
// part sends the entire message back through the typed converter.
func plainChatPart(raw []byte) (token []byte, html bool, rest []byte) {
	if len(raw) == 0 || raw[0] != '{' {
		return nil, false, nil
	}
	raw = trimChatSpace(raw[1:])
	haveType := false
	for i := 0; i < 2; i++ {
		if len(raw) < 6 || raw[0] != '"' || raw[5] != '"' {
			return nil, false, nil
		}
		key := raw[1:5]
		raw = trimChatSpace(raw[6:])
		if len(raw) == 0 || raw[0] != ':' {
			return nil, false, nil
		}
		raw = trimChatSpace(raw[1:])
		switch string(key) {
		case "type":
			if haveType || !bytes.HasPrefix(raw, []byte("\"text\"")) {
				return nil, false, nil
			}
			raw = raw[6:]
			haveType = true
		case "text":
			if token != nil {
				return nil, false, nil
			}
			token, html = chatTextToken(raw)
			if len(token) <= 2 {
				return nil, false, nil
			}
			raw = raw[len(token):]
		default:
			return nil, false, nil
		}
		raw = trimChatSpace(raw)
		if len(raw) == 0 || (i == 0 && raw[0] != ',') || (i == 1 && raw[0] != '}') {
			return nil, false, nil
		}
		raw = trimChatSpace(raw[1:])
	}
	return token, html, raw
}

// appendPlainChatMessage writes only the common shapes. On false the caller
// discards the partial output and marshals the full original message.
func appendPlainChatMessage(dst []byte, m ChatMessage) ([]byte, bool) {
	if m.Role != "user" && m.Role != "system" && m.Role != "developer" && m.Role != "assistant" {
		return nil, false
	}
	assistant := m.Role == "assistant"
	if assistant && (m.ReasoningContent != "" || len(m.ToolCalls) != 0 || m.FunctionCall != nil) {
		return nil, false
	}
	raw := trimChatSpace(m.Content)
	if len(raw) < 2 {
		return nil, false
	}
	dst = append(dst, "{\"type\":\"message\",\"role\":\""...)
	dst = append(dst, m.Role...)
	dst = append(dst, "\",\"content\":"...)
	if assistant {
		dst = append(dst, "[{\"type\":\"output_text\",\"text\":"...)
	}
	switch raw[0] {
	case '"':
		token, html := chatTextToken(raw)
		if token == nil || len(trimChatSpace(raw[len(token):])) != 0 || (assistant && len(token) == 2) {
			return nil, false
		}
		dst = appendChatTextToken(dst, token, html)
	case '[':
		if !assistant {
			dst = append(dst, '[')
		}
		raw = trimChatSpace(raw[1:])
		for count := 0; ; count++ {
			tok, html, next := plainChatPart(raw)
			if tok == nil || len(next) == 0 {
				return nil, false
			}
			if assistant {
				// The typed conversion concatenates output text without a separator.
				if count > 0 {
					dst = dst[:len(dst)-1]
					tok = tok[1:]
				}
				dst = appendChatTextToken(dst, tok, html)
			} else {
				if count > 0 {
					dst = append(dst, ',')
				}
				dst = append(dst, "{\"type\":\"input_text\",\"text\":"...)
				dst = appendChatTextToken(dst, tok, html)
				dst = append(dst, '}')
			}
			if next[0] == ']' && len(trimChatSpace(next[1:])) == 0 {
				break
			}
			if next[0] != ',' {
				return nil, false
			}
			raw = trimChatSpace(next[1:])
		}
		if !assistant {
			dst = append(dst, ']')
		}
	default:
		return nil, false
	}
	if assistant {
		dst = append(dst, '}', ']')
	}
	return append(dst, '}'), true
}
