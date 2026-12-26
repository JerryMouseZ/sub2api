//go:build unit && recoverydisplay

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func recoveryDisplayDelta(kind, id, text string, sequence int) []byte {
	data, _ := json.Marshal(map[string]any{"type": kind, "item_id": id, "output_index": 0, "content_index": 0, "delta": text, "sequence_number": sequence})
	return data
}

func TestOpenAIRecoveryDisplayEverySplit(t *testing.T) {
	for _, kind := range []string{"response.output_text.delta", "response.reasoning_text.delta", "response.reasoning_summary_text.delta"} {
		for _, notice := range openAIRecoveryDisplayNotices {
			for split := 0; split <= len(notice); split++ {
				var filter openAIRecoveryDisplayFilter
				var visible strings.Builder
				for i, text := range []string{"保留摘要 " + notice[:split], notice[split:] + "继续处理"} {
					for _, frame := range filter.process(recoveryDisplayDelta(kind, "item-a", text, i)) {
						visible.WriteString(gjson.GetBytes(frame, "delta").String())
					}
				}
				require.Equal(t, "保留摘要 继续处理", visible.String(), "%s split=%d", kind, split)
			}
		}
	}
}

func TestOpenAIRecoveryDisplayInterleavedAndLookalikes(t *testing.T) {
	var filter openAIRecoveryDisplayFilter
	texts := map[string]string{}
	consume := func(frames [][]byte) {
		for _, frame := range frames {
			if recoveryDisplayDeltaKind(gjson.GetBytes(frame, "type").String()) {
				texts[gjson.GetBytes(frame, "item_id").String()] += gjson.GetBytes(frame, "delta").String()
			}
		}
	}
	notice := openAIRecoveryDisplayNotices[0]
	consume(filter.process(recoveryDisplayDelta("response.output_text.delta", "a", "A"+notice[:25], 1)))
	consume(filter.process(recoveryDisplayDelta("response.output_text.delta", "b", "B Historical reasoning contex", 2)))
	consume(filter.process(recoveryDisplayDelta("response.output_text.delta", "a", notice[25:]+" end", 3)))
	frames := filter.process([]byte(`{"type":"response.completed","sequence_number":4,"response":{"id":"resp-a","status":"completed","output":[],"usage":{"output_tokens":19}}}`))
	consume(frames)
	require.Equal(t, "A end", texts["a"])
	require.Equal(t, "B Historical reasoning contex", texts["b"], "an incomplete lookalike is ordinary text")
	require.Len(t, frames, 2)
	require.EqualValues(t, 4, gjson.GetBytes(frames[0], "sequence_number").Int())
	require.EqualValues(t, 5, gjson.GetBytes(frames[1], "sequence_number").Int())
	require.EqualValues(t, 19, gjson.GetBytes(frames[1], "response.usage.output_tokens").Int())
	require.Empty(t, filter.channels)
}

func TestOpenAIRecoveryDisplayOnlyVisibleText(t *testing.T) {
	notice := openAIRecoveryDisplayNotices[0]
	raw, err := json.Marshal(map[string]any{
		"id": "resp-display", "status": "completed", "usage": map[string]any{"output_tokens": 27},
		"error": map[string]any{"message": notice},
		"output": []any{
			map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "answer" + notice}}},
			map[string]any{"type": "reasoning", "encrypted_content": notice, "summary": []any{map[string]any{"type": "summary_text", "text": openAIRecoveryDisplayNotices[1] + "retained summary"}}},
			map[string]any{"type": "function_call", "call_id": "call-display", "name": "fixture", "arguments": notice},
			map[string]any{"type": "function_call_output", "call_id": "call-display", "output": notice},
		},
	})
	require.NoError(t, err)
	clean := cleanOpenAIRecoveryDisplayPayload(raw)
	require.Equal(t, "answer", gjson.GetBytes(clean, "output.0.content.0.text").String())
	require.Equal(t, "retained summary", gjson.GetBytes(clean, "output.1.summary.0.text").String())
	for _, path := range []string{"id", "status", "usage", "error", "output.1.encrypted_content", "output.2", "output.3"} {
		require.Equal(t, gjson.GetBytes(raw, path).Raw, gjson.GetBytes(clean, path).Raw, path)
	}
	invalid := raw[:len(raw)-1]
	require.Equal(t, invalid, cleanOpenAIRecoveryDisplayPayload(invalid))
}

func TestOpenAIRecoveryDisplaySSEWriter(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	w := &openAIRecoveryDisplayWriter{ResponseWriter: c.Writer}
	notice := openAIRecoveryDisplayNotices[0]
	var input bytes.Buffer
	input.WriteString(": keepalive\n\n")
	for i, text := range []string{"summary" + notice[:30], notice[30:] + " result"} {
		fmt.Fprintf(&input, ": inline comment\nid: fixture-%d\nevent: response.output_text.delta\ndata: %s\n\n", i, recoveryDisplayDelta("response.output_text.delta", "item", text, i))
		input.WriteString(": heartbeat between fragments\n\n")
	}
	input.WriteString("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n")
	for _, b := range input.Bytes() {
		n, err := w.Write([]byte{b})
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}
	w.finish()
	var visible strings.Builder
	forEachOpenAISSEFrame(rec.Body.String(), func(_ string, payload []byte) {
		visible.WriteString(gjson.GetBytes(payload, "delta").String())
	})
	require.Equal(t, "summary result", visible.String())
	require.Contains(t, rec.Body.String(), ": keepalive")
	require.Contains(t, rec.Body.String(), "id: fixture-1")
	require.Contains(t, rec.Body.String(), "response.completed")
	require.NotContains(t, rec.Body.String(), "Historical encrypted")
	other := httptest.NewRecorder()
	otherContext, _ := gin.CreateTestContext(other)
	empty := &openAIRecoveryDisplayWriter{ResponseWriter: otherContext.Writer}
	empty.finish()
	require.False(t, otherContext.Writer.Written(), "an unsent failure must not commit HTTP 200")
}

func TestOpenAIRecoveryDisplayActualHTTPPaths(t *testing.T) {
	notice := openAIRecoveryDisplayNotices[0]
	for _, passthrough := range []bool{false, true} {
		t.Run(fmt.Sprint(passthrough), func(t *testing.T) {
			var wire strings.Builder
			for i, text := range []string{openAIRecoveryDisplayNotices[1][:20], openAIRecoveryDisplayNotices[1][20:] + "actual summary" + notice[:30], notice[30:]} {
				fmt.Fprintf(&wire, "event: response.output_text.delta\ndata: %s\n\n", recoveryDisplayDelta("response.output_text.delta", "item", text, i))
			}
			wire.WriteString("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-display\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":3}}}\n\n")
			svc := newStreamLineageHTTPService(nil)
			svc.toolCorrector = NewCodexToolCorrector()
			c, rec := newStreamLineageTestContext("display-test")
			resp := newStreamLineageSSEResponse(wire.String())
			account := newStreamLineageHTTPAccount()
			var err error
			if passthrough {
				_, err = svc.handleStreamingResponsePassthrough(context.Background(), resp, c, account, time.Now(), "gpt-5.1", "gpt-5.1")
			} else {
				_, err = svc.handleStreamingResponse(context.Background(), resp, c, account, time.Now(), "gpt-5.1", "gpt-5.1")
			}
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Contains(t, rec.Body.String(), "actual summary")
			require.NotContains(t, rec.Body.String(), "Historical reasoning")
			require.NotContains(t, rec.Body.String(), "Historical encrypted")
		})
	}
}

func TestOpenAIRecoveryDisplayActualWebSocket(t *testing.T) {
	serverErrors := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		conn, err := coderws.Accept(w, req, nil)
		if err != nil {
			serverErrors <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		adapter := &openAIWSClientFrameConn{conn: conn}
		notice := openAIRecoveryDisplayNotices[0]
		for i, text := range []string{"visible " + notice[:15], notice[15:] + "summary"} {
			if err = adapter.WriteFrame(req.Context(), coderws.MessageText, recoveryDisplayDelta("response.output_text.delta", "item", text, i)); err != nil {
				serverErrors <- err
				return
			}
		}
		err = adapter.WriteFrame(req.Context(), coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp-ws","status":"completed","output":[]}}`))
		serverErrors <- err
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()
	var text strings.Builder
	for {
		_, frame, err := conn.Read(ctx)
		require.NoError(t, err)
		text.WriteString(gjson.GetBytes(frame, "delta").String())
		if gjson.GetBytes(frame, "type").String() == "response.completed" {
			break
		}
	}
	require.Equal(t, "visible summary", text.String())
	require.NoError(t, <-serverErrors)
}

type recoveryDisplayFailingHeaderWriter struct {
	gin.ResponseWriter
	writes []string
}

func (w *recoveryDisplayFailingHeaderWriter) Write(p []byte) (int, error) {
	w.writes = append(w.writes, string(p))
	return 0, errors.New("fixture downstream write failed")
}

func TestOpenAIRecoveryDisplayFailureHeaderWrite(t *testing.T) {
	for _, event := range []string{"response.failed", "response.incomplete", "error"} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		underlying := &recoveryDisplayFailingHeaderWriter{ResponseWriter: c.Writer}
		writer := &openAIRecoveryDisplayWriter{ResponseWriter: underlying}
		header := "event: " + event + "\n"
		n, err := writer.Write([]byte(header))
		require.Error(t, err, "a failed header must not be acknowledged as buffered success")
		require.Zero(t, n)
		require.Equal(t, []string{header}, underlying.writes)
		writer.finish()
		require.Len(t, underlying.writes, 1, "cleanup cannot retry failed delivery")
	}
}

type stream40Writer struct {
	gin.ResponseWriter
	writes, failAt int
	checksum       uint32
}

func (w *stream40Writer) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failAt {
		return len(p) / 2, io.ErrClosedPipe
	}
	w.checksum = crc32.Update(w.checksum, crc32.IEEETable, p)
	return len(p), nil
}

func BenchmarkOpenAIResponsesStream40Delta(b *testing.B) {
	svc := newStreamLineageHTTPService(nil)
	svc.toolCorrector = NewCodexToolCorrector()
	for _, pass := range []bool{false, true} {
		for _, mode := range []string{"plain", "notice", "disconnect"} {
			b.Run(fmt.Sprintf("pass=%t/%s", pass, mode), func(b *testing.B) {
				var wire strings.Builder
				event := func(kind, fields string) {
					fmt.Fprintf(&wire, "event: response.%s\ndata: {\"type\":\"response.%s\",%s}\n\n", kind, kind, fields)
				}
				event("created", `"response":{"id":"resp_40","created_at":1700000000}`)
				event("in_progress", `"response":{"id":"resp_40"}`)
				event("output_item.added", `"item":{"type":"message","role":"assistant","id":"msg_40"}`)
				event("content_part.added", `"part":{"type":"output_text","text":""}`)
				for i := 0; i < 40; i++ {
					delta := "Hello, world! This is a streamed token chunk."
					if mode == "notice" && i < 2 {
						delta = []string{openAIRecoveryDisplayNotices[0][:30], openAIRecoveryDisplayNotices[0][30:]}[i]
					}
					event("output_text.delta", fmt.Sprintf(`"sequence_number":%d,"item_id":"msg_40","output_index":0,"content_index":0,"delta":%q`, i+4, delta))
				}
				event("output_text.done", `"text":"done"`)
				event("content_part.done", `"part":{"type":"output_text","text":"done"}`)
				event("completed", `"response":{"id":"resp_40","status":"completed","output":[],"usage":{"input_tokens":11,"output_tokens":40}}`)
				account := newStreamLineageHTTPAccount()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					c, _ := newStreamLineageTestContext("stream40")
					w := &stream40Writer{ResponseWriter: c.Writer}
					if mode == "disconnect" {
						w.failAt = 12
					}
					c.Writer = w
					r := &openAIAgentRecoveryRequest{}
					ctx := context.WithValue(c.Request.Context(), openAIAgentRecoveryContextKey{}, r)
					r.delivery = &openAIAgentRecoveryDelivery{ctx: ctx, request: r, service: svc}
					c.Request = c.Request.WithContext(ctx)
					resp := newStreamLineageSSEResponse(wire.String())
					var usage *OpenAIUsage
					var disconnected bool
					if pass {
						res, err := svc.handleStreamingResponsePassthrough(ctx, resp, c, account, time.Now(), "gpt-5.1", "gpt-5.1")
						if err != nil {
							b.Fatal(err)
						}
						usage, disconnected = res.usage, res.clientDisconnect
					} else {
						res, err := svc.handleStreamingResponse(ctx, resp, c, account, time.Now(), "gpt-5.1", "gpt-5.1")
						if err != nil {
							b.Fatal(err)
						}
						usage, disconnected = res.usage, res.clientDisconnect
					}
					if usage.InputTokens != 11 || usage.OutputTokens != 40 || disconnected != (w.failAt != 0) {
						b.Fatalf("usage=%+v disconnected=%v", usage, disconnected)
					}
					b.ReportMetric(float64(w.checksum), "crc32")
					b.ReportMetric(float64(w.writes), "writes/op")
				}
			})
		}
	}
}

func TestOpenAIRecoveryDisplayOrdinaryDelta(t *testing.T) {
	const fields = `"type":"response.output_text.delta","delta":"hello\n世界"`
	text, ok := ordinaryOpenAITextDelta("{" + fields + "}")
	require.True(t, ok)
	require.Equal(t, "hello\n世界", text)
	for _, extra := range []string{`"type":"error"`, `"delta":"duplicate"`, `"item":{}`, `"response":{}`, `"call_id":"tool"`, `"\u0069tem":{}`, `"output_index":1.5`, `"sequence_number":1e100`} {
		_, ok := ordinaryOpenAITextDelta("{" + fields + "," + extra + "}")
		require.False(t, ok, extra)
	}
	// Excessive nesting must be rejected before any recursive JSON validator runs.
	deep := strings.Repeat("[", 50000) + strings.Repeat("]", 50000)
	_, ok = ordinaryOpenAITextDelta(deep)
	require.False(t, ok)
	_, ok = ordinaryOpenAITextDelta(`{"type":"response.output_text.delta","delta":"ok","logprobs":` + deep + `}`)
	require.False(t, ok)
}

func TestOpenAIRecoveryDisplayMalformedUTF8DeltaNormalized(t *testing.T) {
	var filter openAIRecoveryDisplayFilter
	raw := []byte("{\"type\":\"response.output_text.delta\",\"delta\":\"bad\xffbyte\"}")
	frames := filter.process(raw)
	require.Len(t, frames, 1)
	require.NotEqual(t, string(raw), string(frames[0]))
	require.Contains(t, string(frames[0]), "bad\ufffdbyte")
}

func TestOpenAIRecoveryDisplayFastPathEdgeCases(t *testing.T) {
	// Single-char trailing prefix ('[' or 'H') must not bypass the filter.
	for _, notice := range openAIRecoveryDisplayNotices {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		w := &openAIRecoveryDisplayWriter{ResponseWriter: c.Writer}
		_, err := fmt.Fprintf(w, "event: response.output_text.delta\ndata: %s\n\n", recoveryDisplayDelta("response.output_text.delta", "item", "pre "+notice[:1], 0))
		require.NoError(t, err)
		_, err = fmt.Fprintf(w, "event: response.output_text.delta\ndata: %s\n\n", recoveryDisplayDelta("response.output_text.delta", "item", notice[1:]+" post", 1))
		require.NoError(t, err)
		_, err = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n"))
		require.NoError(t, err)
		w.finish()
		var visible strings.Builder
		forEachOpenAISSEFrame(rec.Body.String(), func(_ string, payload []byte) {
			visible.WriteString(gjson.GetBytes(payload, "delta").String())
		})
		require.Equal(t, "pre  post", visible.String(), "notice=%q", notice)
	}

	// Escaped notice characters (\u0048) must not bypass the filter.
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	w := &openAIRecoveryDisplayWriter{ResponseWriter: c.Writer}
	escaped := strings.Replace(openAIRecoveryDisplayNotices[1], "H", `\u0048`, 1)
	_, err := fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"item_id\":\"item\",\"output_index\":0,\"content_index\":0,\"delta\":\"ok %s done\",\"sequence_number\":0}\n\n", escaped)
	require.NoError(t, err)
	w.finish()
	var visible strings.Builder
	forEachOpenAISSEFrame(rec.Body.String(), func(_ string, payload []byte) {
		visible.WriteString(gjson.GetBytes(payload, "delta").String())
	})
	require.Equal(t, "ok  done", visible.String())
}

type discardGinResponseWriter struct {
	gin.ResponseWriter
	written int
}

func (w *discardGinResponseWriter) Write(p []byte) (int, error) {
	w.written += len(p)
	return len(p), nil
}

func BenchmarkOpenAIRecoveryDisplayWriterOrdinarySSE(b *testing.B) {
	frames := make([][]byte, 0, 47)
	add := func(kind, fields string) {
		frames = append(frames, []byte(fmt.Sprintf("event: response.%s\ndata: {\"type\":\"response.%s\",%s}\n\n", kind, kind, fields)))
	}
	add("created", `"response":{"id":"resp_40","created_at":1700000000}`)
	add("in_progress", `"response":{"id":"resp_40"}`)
	add("output_item.added", `"item":{"type":"message","role":"assistant","id":"msg_40"}`)
	add("content_part.added", `"part":{"type":"output_text","text":""}`)
	for i := 0; i < 40; i++ {
		add("output_text.delta", fmt.Sprintf(`"sequence_number":%d,"item_id":"msg_40","output_index":0,"content_index":0,"delta":"Hello, world! This is a streamed token chunk."`, i+4))
	}
	add("output_text.done", `"text":"done"`)
	add("content_part.done", `"part":{"type":"output_text","text":"done"}`)
	add("completed", `"response":{"id":"resp_40","status":"completed","output":[],"usage":{"input_tokens":11,"output_tokens":40}}`)

	b.Run("complete_events", func(b *testing.B) {
		dst := &discardGinResponseWriter{}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w := &openAIRecoveryDisplayWriter{ResponseWriter: dst}
			for _, f := range frames {
				if _, err := w.Write(f); err != nil {
					b.Fatal(err)
				}
			}
			w.finish()
		}
	})

	lines := make([][]byte, 0, len(frames)*3)
	for _, f := range frames {
		for _, part := range bytes.SplitAfter(f, []byte("\n")) {
			if len(part) > 0 {
				lines = append(lines, part)
			}
		}
	}
	b.Run("line_by_line_passthrough", func(b *testing.B) {
		dst := &discardGinResponseWriter{}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w := &openAIRecoveryDisplayWriter{ResponseWriter: dst, preserveLineWrites: true}
			for _, line := range lines {
				if _, err := w.Write(line); err != nil {
					b.Fatal(err)
				}
			}
			w.finish()
		}
	})
}
