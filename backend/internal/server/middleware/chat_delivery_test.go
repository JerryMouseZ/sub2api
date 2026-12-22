//go:build unit

package middleware

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestChatDoneScannerFrameBoundaries(t *testing.T) {
	cases := []struct {
		msg  string
		done bool
	}{
		{"data: [DONE]\n\n", true},
		{"data:[DONE]\r\n\r\n", true},
		{"event: last\n:keep-alive\ndata: [DONE]\n\n", true},
		{"data: " + strings.Repeat("a", 66000) + "\n\ndata: [DONE]\n\n", true},
		{"data: [DONE]\n", false},
		{"data: [DONE]", false},
		{":data: [DONE]\n\n", false},
		{"data: {\"x\":\"[DONE]\"}\n\n", false},
		{"data: [DONE]and more\n\n", false},
		{"data: prefix\ndata: [DONE]\n\n", false},
		{"data: [DONE]\ndata: suffix\n\n", false},
		{"data: [DONE]\ndata: [DONE]\n\n", false},
	}
	for i, c := range cases {
		for split := 0; split <= len(c.msg); split++ {
			if len(c.msg) > 1000 && split > 50 && split < len(c.msg)-50 {
				continue
			}
			var scanner chatDoneScanner
			scanChatDone(&scanner, c.msg[:split])
			scanChatDone(&scanner, []byte(c.msg[split:]))
			require.Equal(t, c.done, scanner.done, "case %d split %d", i, split)
		}
		var scanner chatDoneScanner
		for j := 0; j < len(c.msg); j++ {
			scanChatDone(&scanner, c.msg[j:j+1])
		}
		require.Equal(t, c.done, scanner.done, "case %d fragmented", i)
	}
}

func TestChatDeliveryCountersAndFlush(t *testing.T) {
	gin.SetMode(gin.TestMode)
	snapshot := func() service.ChatDeliveryStats { return service.UsageBillingFailureStats().ChatStreams }
	before := snapshot()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
	original := c.Writer
	finish := ObserveChatDelivery(c)
	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	_, err := c.Writer.WriteString("data: hello\n\ndata: [DO")
	require.NoError(t, err)
	c.Writer.Flush()
	require.True(t, rec.Flushed)
	require.Equal(t, "data: hello\n\ndata: [DO", rec.Body.String())
	_, err = c.Writer.Write([]byte("NE]\n\n"))
	require.NoError(t, err)
	cancel()
	finish()
	require.Same(t, original, c.Writer)
	want := before
	want.DoneWritten++
	want.CanceledWithDone++
	require.Equal(t, want, snapshot())
	require.Equal(t, "data: hello\n\ndata: [DONE]\n\n", rec.Body.String())
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/chat/completions", nil)
	finish = ObserveChatDelivery(c)
	c.JSON(200, gin.H{"text": "[DONE]"})
	finish()
	require.Equal(t, want, snapshot())
}

type chatPartialWriter struct{ gin.ResponseWriter }

func (w chatPartialWriter) Write(p []byte) (int, error) {
	n, _ := w.ResponseWriter.Write(p[:len(p)-1])
	return n, io.ErrUnexpectedEOF
}

func TestChatDeliveryPartialWriteIsNotCompletion(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/chat/completions", nil)
	c.Writer = chatPartialWriter{c.Writer}
	before := service.UsageBillingFailureStats().ChatStreams
	finish := ObserveChatDelivery(c)
	c.Header("Content-Type", "text/event-stream")
	_, err := c.Writer.Write([]byte("data: [DONE]\n\n"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	cancel()
	finish()
	before.WithoutDone++
	before.CanceledWithoutDone++
	before.WriteFailed++
	require.Equal(t, before, service.UsageBillingFailureStats().ChatStreams)
}

func BenchmarkChatDoneScanner(b *testing.B) {
	data := []byte("data: " + strings.Repeat("x", 4096) + "\n\ndata: [DONE]\n\n")
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		var s chatDoneScanner
		scanChatDone(&s, data)
		if !s.done {
			b.Fatal("terminal frame missed")
		}
	}
}
