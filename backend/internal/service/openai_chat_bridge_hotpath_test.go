package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
)

const chatBridgeBegin = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-4o-mini\"}}\n\n"
const chatBridgeDelta = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"one\",\"content_index\":0,\"delta\":\"hello\"}\n\n"
const chatBridgeEnd = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-4o-mini\",\"status\":\"completed\",\"usage\":{\"input_tokens\":12,\"output_tokens\":3}}}\n\n"

func BenchmarkChatBridgeBurst40(b *testing.B) {
	for _, tc := range []struct {
		name     string
		interval int
	}{{"sync", 0}, {"timed", 30}} {
		b.Run(tc.name, func(b *testing.B) {
			s := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{StreamDataIntervalTimeout: tc.interval}}}
			body := chatBridgeBegin + strings.Repeat(chatBridgeDelta, 40) + chatBridgeEnd
			a := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
			b.ReportAllocs()
			for b.Loop() {
				resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				r, err := s.handleChatStreamingResponse(resp, c, a, "gpt-4o-mini", "gpt-4o-mini", "gpt-4o-mini", time.Now(), 32768)
				if err != nil || r == nil || r.Usage.OutputTokens != 3 || !strings.HasSuffix(rec.Body.String(), "data: [DONE]\n\n") {
					b.Fatalf("invalid stream: %v", err)
				}
			}
		})
	}
}

func TestChatBridgeScannerLineWindowAndTruncation(t *testing.T) {
	for _, interval := range []int{0, 30} {
		for _, tc := range []struct {
			name                      string
			maxLine, payload          int
			terminal, boolDone, valid bool
		}{
			{"grow from 4KiB", 128 << 10, 95 << 10, true, false, true},
			{"retain historic 64KiB floor", 4096, 55 << 10, true, false, true},
			{"configured maximum enforced", 96 << 10, 110 << 10, true, false, false},
			{"missing terminal", 128 << 10, 1, false, false, false},
			{"DONE not an upstream terminal", 128 << 10, 1, false, true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body := chatBridgeBegin + strings.Replace(chatBridgeDelta, "hello", strings.Repeat("x", tc.payload), 1)
				if tc.terminal {
					body += chatBridgeEnd
				}
				if tc.boolDone {
					body += "data: [DONE]\n\n"
				}
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				s := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{StreamDataIntervalTimeout: interval, MaxLineSize: tc.maxLine}}}
				resp := &http.Response{Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), StatusCode: 200}
				res, err := s.handleChatStreamingResponse(resp, c, &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}, "m", "m", "m", time.Now(), 0)
				result := rec.Body.String()
				if tc.valid {
					if err != nil || res == nil || res.Usage.InputTokens != 12 || res.Usage.OutputTokens != 3 || !strings.Contains(result, strings.Repeat("x", tc.payload)) || strings.Count(result, "data: [DONE]") != 1 {
						t.Fatalf("bad complete result: err=%v wire=%d", err, len(result))
					}
				} else if err == nil || strings.Contains(result, "data: [DONE]") {
					t.Fatalf("accepted incomplete result: err=%v", err)
				}
			})
		}
	}
}

func TestChatBridgeFrameParserSingleAndMultiline(t *testing.T) {
	var p openAICompatSSEFrameParser
	for _, tc := range []struct {
		fields []string
		want   string
	}{
		{nil, ""}, {[]string{""}, ""}, {[]string{"a"}, "a"}, {[]string{"", "b"}, "\nb"},
		{[]string{"a", "", "c"}, "a\n\nc"}, {[]string{"z"}, "z"},
	} {
		p.AddLine("event: one")
		for _, v := range tc.fields {
			p.AddLine("data: " + v)
		}
		frame, ok := p.Finish()
		if frame.Data != tc.want || frame.EventType != "one" || ok != (tc.want != "") {
			t.Fatalf("unexpected frame: %#v, %v", frame, ok)
		}
	}
}

// Returning from a timeout does not necessarily interrupt the transport's
// in-progress Read. The scanner's small pooled buffer must remain exclusively
// owned by that reader until it is safe to reuse.
type chatBridgeBlockedReader struct {
	started chan *byte
	release chan struct{}
}

func (r *chatBridgeBlockedReader) Read(p []byte) (int, error) {
	r.started <- &p[0]
	<-r.release
	return copy(p, "late upstream bytes"), io.EOF
}
func (r *chatBridgeBlockedReader) Close() error { return nil }
func TestChatBridgeTimeoutDoesNotRecycleReadingBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &chatBridgeBlockedReader{started: make(chan *byte, 1), release: make(chan struct{})}
		done := make(chan error, 1)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		s := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{StreamDataIntervalTimeout: 1}}}
		resp := &http.Response{Header: make(http.Header), Body: reader, StatusCode: 200}
		go func() {
			_, err := s.handleChatStreamingResponse(resp, c, &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}, "m", "m", "m", time.Now(), 0)
			done <- err
		}()
		borrowed := <-reader.started
		time.Sleep(2 * time.Second)
		err := <-done
		buf := chatSSEStartBuffers.Get().(*chatSSEStartBuffer)
		defer chatSSEStartBuffers.Put(buf)
		copy(buf[:], "another stream")
		close(reader.release)
		synctest.Wait()
		if err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("expected timeout; got %v", err)
		}
		if borrowed == &buf[0] || string(buf[:14]) != "another stream" {
			t.Fatal("recycled an upstream buffer while Read was still active")
		}
	})
}
