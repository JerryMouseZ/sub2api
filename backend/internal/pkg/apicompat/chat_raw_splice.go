package apicompat

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"unicode/utf8"
)

// extractRawJSONStringLiteral returns a view of a single JSON string token.
// Leave Unicode escape normalization and invalid UTF-8 replacement to encoding/json.
func extractRawJSONStringLiteral(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.Trim(raw, " \t\r\n")
	if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
		return nil, false
	}
	for s := trimmed[1 : len(trimmed)-1]; len(s) > 0; {
		if len(s) >= 8 {
			w := binary.LittleEndian.Uint64(s)
			// High bits detect non-ASCII and subtraction underflow for
			// controls. Adding one to ASCII flags DEL. XOR maps each
			// delimiter to zero for the same underflow test.
			const ones = 0x0101010101010101
			const high = 0x8080808080808080
			special := w | (w - 0x20*ones) | (w + ones) |
				((w ^ ('"' * ones)) - ones) | ((w ^ ('\\' * ones)) - ones)
			if special&high == 0 {
				s = s[8:]
				continue
			}
		}
		switch c := s[0]; {
		case c < 0x20 || c == '"':
			return nil, false
		case c == '\\':
			if len(s) < 2 {
				return nil, false
			}
			switch s[1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				s = s[2:]
			default:
				return nil, false
			}
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(s)
			if r == utf8.RuneError && size == 1 {
				return nil, false
			}
			s = s[size:]
		default:
			s = s[1:]
		}
	}
	return trimmed, true
}

func isPlainChatRole(role string) bool {
	return role == "system" || role == "developer" || role == "user"
}
