package repository

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type gzipBrokenReader struct{}

func (gzipBrokenReader) Read([]byte) (int, error) { return 0, errors.New("read failure") }

func TestUpstreamGzipKeepsReplaysIndependent(t *testing.T) {
	svc := newGzipTestService("example.invalid")
	original := gzipRepeatableJSON()
	first := svc.gzipUpstreamRequestBody(newGzipJSONRequest(t, "example.invalid", original))
	require.Equal(t, "gzip", first.Header.Get("Content-Encoding"))
	for i := 0; i < 6; i++ {
		next := strings.ReplaceAll(original, "brown", fmt.Sprintf("colour-%d", i))
		out := svc.gzipUpstreamRequestBody(newGzipJSONRequest(t, "example.invalid", next))
		require.Equal(t, next, gunzipTestBody(t, out.Body))
	}
	require.Equal(t, original, gunzipTestBody(t, first.Body))
	replay, err := first.GetBody()
	require.NoError(t, err)
	require.Equal(t, original, gunzipTestBody(t, replay))
}

func TestUpstreamGzipReadFailureDoesNotConsumeOriginal(t *testing.T) {
	svc := newGzipTestService("example.invalid")
	for _, failure := range []string{"short", "error"} {
		raw := gzipRepeatableJSON()
		req := newGzipJSONRequest(t, "example.invalid", raw)
		if failure == "short" {
			req.ContentLength++
		} else {
			req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(gzipBrokenReader{}), nil }
		}
		out := svc.gzipUpstreamRequestBody(req)
		require.Same(t, req, out)
		b, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		require.Equal(t, raw, string(b))
		require.NoError(t, req.Body.Close())
	}
}

func BenchmarkUpstreamGzipWire(b *testing.B) {
	svc := newGzipTestService("example.invalid")
	raw := `{"content":"` + strings.Repeat("0123456789abcdef", 1331*64) + `"}`
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		req, err := http.NewRequest(http.MethodPost, "https://example.invalid/v1/responses", strings.NewReader(raw))
		if err != nil {
			b.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		out := svc.gzipUpstreamRequestBody(req)
		if out == req {
			b.Fatal("did not compress")
		}
		_ = out.Body.Close()
	}
}
