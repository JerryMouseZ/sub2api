package middleware

import (
	"bytes"
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// ObserveChatDelivery is installed only at Chat Completions dispatch. It
// forwards every write to the original writer first. Never buffer a response,
// flush on behalf of a handler, or interpret a successful write as a client ACK.
func ObserveChatDelivery(c *gin.Context) func() {
	w := &chatDeliveryWriter{ResponseWriter: c.Writer}
	c.Writer = w
	ctx := c.Request.Context()
	return func() {
		c.Writer = w.ResponseWriter
		if !w.sse && !(w.Written() && isChatSSE(w.Header())) {
			return
		}
		canceled := ctx.Err() != nil
		service.RecordChatDelivery(w.end.done, w.failed, canceled)
		if entry := logger.FromContext(ctx).Check(zap.DebugLevel, "gateway.chat_stream_finished"); entry != nil {
			entry.Write(zap.Bool("done_written", w.end.done), zap.Bool("write_failed", w.failed),
				zap.Bool("context_canceled", canceled), zap.Int("http_status", w.Status()))
		}
	}
}

type chatDeliveryWriter struct {
	gin.ResponseWriter
	end                  chatDoneScanner
	checked, sse, failed bool
}

func (w *chatDeliveryWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func isChatSSE(h http.Header) bool {
	mime, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	return strings.EqualFold(strings.TrimSpace(mime), "text/event-stream")
}
func (w *chatDeliveryWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	recordChatWrite(w, p, n, err)
	return n, err
}
func (w *chatDeliveryWriter) WriteString(s string) (int, error) {
	n, err := w.ResponseWriter.WriteString(s)
	recordChatWrite(w, s, n, err)
	return n, err
}

func recordChatWrite[T string | []byte](w *chatDeliveryWriter, p T, n int, err error) {
	if !w.checked {
		w.sse = isChatSSE(w.Header())
		w.checked = true
	}
	if !w.sse {
		return
	}
	if !w.failed && n > 0 {
		scanChatDone(&w.end, p[:min(n, len(p))])
	}
	if err != nil || n != len(p) {
		w.failed = true
	}
}

// Only inspect a short line prefix. A terminal event must contain a single
// data field exactly equal to [DONE] and end in an empty line. A literal in
// generated text, a comment, or a partial write must never count.
type chatDoneScanner struct {
	line                      [16]byte
	used                      int
	otherData, terminal, done bool
}

func scanChatDone[T string | []byte](s *chatDoneScanner, p T) {
	for len(p) > 0 && !s.done {
		i := -1
		switch b := any(p).(type) {
		case string:
			i = strings.IndexByte(b, '\n')
		case []byte:
			i = bytes.IndexByte(b, '\n')
		}
		size := i
		if size < 0 {
			size = len(p)
		}
		// A full prefix is already too long to be a [DONE] field.
		space := min(size, len(s.line)-s.used)
		for j := 0; j < space; j++ {
			s.line[s.used+j] = p[j]
		}
		s.used += space
		if i < 0 {
			return
		}
		line := s.line[:s.used]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		switch {
		case len(line) == 0:
			s.done = s.terminal && !s.otherData
			s.terminal, s.otherData = false, false
		case string(line) == "data: [DONE]" || string(line) == "data:[DONE]":
			s.otherData = s.otherData || s.terminal
			s.terminal = true
		case string(line) == "data" || bytes.HasPrefix(line, []byte("data:")):
			s.otherData = true
		}
		s.used = 0
		p = p[i+1:]
	}
}
