package service

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

const bufferedSSEPoolPayload = `{"type":"response.completed","response":{"id":"resp_pool","usage":{"output_tokens":7}}}`
const bufferedSSEPoolEvent = "data: " + bufferedSSEPoolPayload + "\n\n"

func TestBufferedSSEPoolTerminal(t *testing.T) {
	svc := &OpenAIGatewayService{cfg: &config.Config{}}
	svc.cfg.Gateway.MaxLineSize = 192 << 10
	largeID := strings.Repeat("x", 128<<10)
	for _, tc := range []struct{ name, id, suffix string }{
		{"normal", "resp_pool", "\r\n\r\n"},
		{"oversized", largeID, "\n\n"},
		{"invalid UTF-8", "bad\xffid", "\n\n"},
		{"EOF without delimiter", "resp_eof", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := strings.Replace(bufferedSSEPoolPayload, "resp_pool", tc.id, 1)
			body := io.NopCloser(strings.NewReader("data: " + payload + tc.suffix))
			response, usage, _, _, kind, raw, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: body}, nil, nil, "pool", "")
			require.NoError(t, err)
			require.NotNil(t, response)
			require.Equal(t, strings.ToValidUTF8(tc.id, "�"), response.ID)
			require.Equal(t, 7, usage.OutputTokens)
			require.Equal(t, "response.completed", kind)
			require.Equal(t, payload, string(raw))
		})
	}
}

func TestBufferedSSEPoolErrorPrecedence(t *testing.T) {
	svc := &OpenAIGatewayService{cfg: &config.Config{}}
	svc.cfg.Gateway.MaxLineSize = 96 << 10
	readErr := errors.New("interrupted read")
	for _, tc := range []struct {
		name, input string
		tail, want  error
		terminal    bool
	}{
		{"too long before terminal", strings.Repeat("x", 128<<10) + "\n" + bufferedSSEPoolEvent, readErr, bufio.ErrTooLong, false},
		{"truncated EOF", `data: {"type":`, io.EOF, nil, false},
		{"pending frame before read error", strings.TrimSpace(bufferedSSEPoolEvent), readErr, readErr, false},
		{"complete frame before read error", bufferedSSEPoolEvent, readErr, nil, true},
		{"canceled read", "", context.Canceled, context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := io.NopCloser(io.MultiReader(strings.NewReader(tc.input), iotest.ErrReader(tc.tail)))
			response, _, _, _, _, _, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: body}, nil, nil, "pool", "")
			require.ErrorIs(t, err, tc.want)
			if tc.want != nil {
				var wrapped *openAICompatBufferedReadError
				require.ErrorAs(t, err, &wrapped)
			}
			require.Equal(t, tc.terminal, response != nil)
		})
	}
}

type bufferedSSEPoolBlockedReader struct {
	ctx     context.Context
	started chan *byte
	release chan struct{}
}

func (r *bufferedSSEPoolBlockedReader) Read(p []byte) (int, error) {
	r.started <- &p[0]
	<-r.ctx.Done()
	<-r.release
	return copy(p, "late bytes"), r.ctx.Err()
}

func TestBufferedSSEPoolBlockedCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r := &bufferedSSEPoolBlockedReader{ctx, make(chan *byte), make(chan struct{})}
		svc := &OpenAIGatewayService{cfg: &config.Config{}}
		svc.cfg.Gateway.StreamDataIntervalTimeout = 1
		result := make(chan error, 1)
		go func() {
			_, _, _, _, _, _, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: io.NopCloser(r)}, nil, nil, "pool", "")
			result <- err
		}()
		old := <-r.started
		cancel()
		// Cancellation need not interrupt a transport read immediately. Let the
		// timeout return the caller while the scanner still owns the read slice.
		time.Sleep(2 * time.Second)
		err := <-result
		buf := getSSEScannerBuf64K()
		defer putSSEScannerBuf64K(buf)
		close(r.release)
		copy(buf[:], "other request")
		require.ErrorContains(t, err, "data interval timeout")
		require.False(t, old == &buf[0], "pool returned a buffer still in Read")
		synctest.Wait()
		require.Equal(t, "other request", string(buf[:13]))
	})
}

func BenchmarkBufferedSSEPool(b *testing.B) {
	svc := &OpenAIGatewayService{}
	b.ReportAllocs()
	for b.Loop() {
		body := io.NopCloser(strings.NewReader(bufferedSSEPoolEvent))
		response, usage, _, _, _, _, err := svc.readOpenAICompatBufferedTerminal(&http.Response{Body: body}, nil, nil, "pool", "")
		if err != nil || response == nil || usage.OutputTokens != 7 {
			b.Fatalf("unexpected terminal: %v, %v", response, err)
		}
	}
}
