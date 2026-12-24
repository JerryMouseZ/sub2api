package apicompat

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math/bits"
	"unicode/utf8"
)

const (
	chatOnes = 0x0101010101010101
	chatHigh = 0x8080808080808080
)

// w flags non-ASCII. Subtraction flags controls and XOR matches.
// Borrow can only mark extra lanes after the first hit.
func rawStringSpecial(w uint64) uint64 {
	return w | (w - 0x20*chatOnes) |
		((w ^ ('"' * chatOnes)) - chatOnes) | ((w ^ ('\\' * chatOnes)) - chatOnes)
}

// extractRawJSONStringLiteral returns a view of a single JSON string token.
// Leave Unicode escape normalization and invalid UTF-8 replacement to encoding/json.
func extractRawJSONStringLiteral(raw json.RawMessage) (json.RawMessage, bool) {
	trimmed := bytes.Trim(raw, " \t\r\n")
	if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
		return nil, false
	}
	for s := trimmed[1 : len(trimmed)-1]; len(s) > 0; {
		for len(s) >= 32 {
			block := s[:32]
			mask := rawStringSpecial(binary.LittleEndian.Uint64(block)) |
				rawStringSpecial(binary.LittleEndian.Uint64(block[8:])) |
				rawStringSpecial(binary.LittleEndian.Uint64(block[16:])) |
				rawStringSpecial(binary.LittleEndian.Uint64(block[24:]))
			if mask&chatHigh != 0 {
				break
			}
			s = s[32:]
		}
		if len(s) == 0 {
			break
		}
		if len(s) >= 8 {
			mask := rawStringSpecial(binary.LittleEndian.Uint64(s))
			n := bits.TrailingZeros64(mask&chatHigh) / 8
			if n == 8 {
				s = s[8:]
				continue
			}
			s = s[n:]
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
