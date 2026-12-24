package service

import (
	"encoding/binary"
	"encoding/json"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
)

// Limit optional indexing work. Larger requests still use the standalone
// scanner, with its original key and message handling.
const (
	chatIndexMaxKeysPerObject = 64
	chatIndexMaxMessages      = 1024
)

// The envelope accepts a wider JSON dialect than the zero-copy bridge.
// Once disqualified, a request can never regain eligibility during the walk.
type chatValidatedIndex struct {
	eligible, hasUnicodeEscape bool
	bodyLen                    int
	inline                     [8][2]int
	spans                      [][2]int
}

func (idx *chatValidatedIndex) record(start, end int) {
	// Bound retained offsets even for inputs with many tiny messages.
	if len(idx.spans) == chatIndexMaxMessages {
		idx.eligible = false
		return
	}
	idx.spans = append(idx.spans, [2]int{start, end})
}

func (idx *chatValidatedIndex) decode(body []byte, dst *apicompat.ChatCompletionsRequest) bool {
	size := len(body)
	for _, span := range idx.spans {
		size -= span[1] - span[0]
	}
	// Reserve separate scratch for RawMessage.UnmarshalJSON's copies of
	// "null". Neither the header nor those placeholders escape the decode.
	header := make([]byte, 0, size+8*len(idx.spans))
	req := apicompat.ChatCompletionsRequest{Messages: make([]apicompat.ChatMessage, len(idx.spans))}
	copied := 0
	for i, span := range idx.spans {
		header = append(header, body[copied:span[0]]...)
		header = append(header, "null"...)
		copied = span[1]
		off := size + 4*(len(idx.spans)+i)
		req.Messages[i].Content = header[off : off : off+4]
	}
	header = append(header, body[copied:]...)
	if json.Unmarshal(header, &req) != nil || len(req.Messages) != len(idx.spans) {
		return false
	}
	for i, span := range idx.spans {
		req.Messages[i].Content = body[span[0]:span[1]:span[1]]
	}
	*dst = req
	return true
}

// Keys borrow the immutable input only while the current object is open.
type chatObjectKeys struct {
	small [8]string
	n     int
	more  map[string]struct{}
}

func (keys *chatObjectKeys) addForIndex(key string) bool {
	return keys.n+len(keys.more) < chatIndexMaxKeysPerObject && keys.add(key)
}

func (keys *chatObjectKeys) add(key string) bool {
	for i := 0; i < len(key); i++ {
		if key[i] == '\\' || key[i] >= 128 || (key[i] >= 'A' && key[i] <= 'Z') {
			return false
		}
	}
	if slices.Contains(keys.small[:keys.n], key) {
		return false
	}
	if keys.n < len(keys.small) {
		keys.small[keys.n] = key
		keys.n++
		return true
	}
	if keys.more == nil {
		keys.more = make(map[string]struct{})
	}
	if _, found := keys.more[key]; found {
		return false
	}
	keys.more[key] = struct{}{}
	return true
}

// Stop on controls, non-ASCII, quotes and escapes. DEL is valid JSON text.
func chatPlainStringRunGeneric(b []byte) int {
	i := 0
	for ; len(b)-i >= 8; i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if w&0x8080808080808080 != 0 ||
			openAIResponsesJSONWordHasZeroByte(w&0xe0e0e0e0e0e0e0e0) ||
			openAIResponsesJSONWordHasZeroByte(w^0x2222222222222222) ||
			openAIResponsesJSONWordHasZeroByte(w^0x5c5c5c5c5c5c5c5c) {
			break
		}
	}
	for ; i < len(b); i++ {
		if c := b[i]; c < 0x20 || c >= 0x80 || c == '"' || c == '\\' {
			break
		}
	}
	return i
}
