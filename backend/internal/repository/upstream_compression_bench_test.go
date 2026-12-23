package repository

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
)

func BenchmarkUpstreamGzipCompression(b *testing.B) {
	body := bytes.Repeat([]byte("upstream request compression benchmark payload "), 1<<14)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for i := 0; i < b.N; i++ {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://example.com", bytes.NewReader(body))
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
		req.ContentLength = int64(len(body))
		var dst bytes.Buffer
		if !compressUpstreamRequestBody(req, "gzip", &dst) {
			b.Fatal("compression failed")
		}
	}
}
