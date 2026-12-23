package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
)

func distillBenchmarkBody(b *testing.B) []byte {
	const start = `{"model":"gpt-5.4","stream":false,"prompt_cache_key":"synthetic","messages":[{"role":"system","content":"Summarize the samples."},{"role":"user","content":"Compare readings."},{"role":"assistant","content":"Send the observations."},{"role":"user","content":"`
	const end = `"}]}`
	p := make([]byte, 1370000)
	copy(p, start)
	sample := []byte("Sensor 0 measured 00.00 units at station 000. ")
	seed := uint32(42)
	for i := len(start); i < len(p)-len(end); i++ {
		c := sample[(i-len(start))%len(sample)]
		if c == '0' {
			seed = 1664525*seed + 1013904223
			c += byte(seed>>24) % 10
		}
		p[i] = c
	}
	copy(p[len(p)-len(end):], end)
	b.ReportAllocs()
	b.SetBytes(int64(len(p)))
	return p
}

type distillBenchUpstream struct{ HTTPUpstream }

func (distillBenchUpstream) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	defer r.Body.Close()
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		return nil, err
	}
	const event = `data: {"type":"response.completed","response":{"id":"resp_test","status":"completed","model":"gpt-5.4","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}

`
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(event))}, nil
}

// Isolate service forwarding, leaving socket costs to the handler wire replay.
func BenchmarkDistillReplay_EndToEndChatForward_1370KB(b *testing.B) {
	p := distillBenchmarkBody(b)
	gin.SetMode(gin.TestMode)
	svc := &OpenAIGatewayService{cfg: structuredInputRetryTestConfig(), httpUpstream: distillBenchUpstream{}}
	a := structuredInputRetryTestAccount()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(p))
		result, err := svc.ForwardAsChatCompletions(context.Background(), c, a, p, "synthetic", "")
		if err != nil || result == nil || result.Usage.OutputTokens != 2 || w.Code != 200 || !strings.Contains(w.Body.String(), "summary") {
			b.Fatalf("forward: %v %v %s", err, result, w.Body)
		}
	}
}
func BenchmarkDistillReplay_ZstdDecode_1370KB(b *testing.B) {
	p := distillBenchmarkBody(b)
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		b.Fatal(err)
	}
	wire := enc.EncodeAll(p, nil)
	enc.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(wire))
		req.Header.Set("Content-Encoding", "zstd")
		decoded, err := httputil.ReadRequestBodyWithPrealloc(req)
		if err != nil || len(decoded) != len(p) || i == 0 && !bytes.Equal(decoded, p) {
			b.Fatalf("decode: %v length %d", err, len(decoded))
		}
	}
}
func BenchmarkDistillReplay_UpstreamGzip_1370KB(b *testing.B) {
	p := distillBenchmarkBody(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var buf bytes.Buffer
		w, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = w.Write(p); err != nil {
			b.Fatal(err)
		}
		if err = w.Close(); err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(buf.Len()), "wire-B/op")
	}
}
