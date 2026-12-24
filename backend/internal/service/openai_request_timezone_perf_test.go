//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"go.uber.org/zap"
)

func TestTimezoneWireReplayIsImmutable(t *testing.T) {
	probe := &egressTimezoneProber{probe: func(_ context.Context, proxy string) (*ProxyExitInfo, int64, error) {
		return &ProxyExitInfo{IP: "203.0.113.20", Timezone: proxy}, 0, nil
	}}
	svc := timezoneAutoService(true, true, probe)
	account := &Account{ID: 1, Platform: PlatformOpenAI}
	ctx := svc.withRequestTimezoneEgress(logger.IntoContext(t.Context(), zap.NewNop()), account)
	original := localeTestBody([]string{"<environment_context><timezone>UTC</timezone></environment_context>"}, nil)
	original = bytes.ReplaceAll(original, []byte("timezone"), []byte(`ti\u006dezone`))
	saved := bytes.Clone(original)
	req, err := http.NewRequestWithContext(ctx, "POST", "https://example.com", bytes.NewReader(original))
	require.NoError(t, err)
	req.GetBody = openAIWireGetBody(original)
	req.Header.Set("X-Timezone", "UTC")
	for _, name := range []string{"Asia/Tokyo", "Asia/Singapore"} {
		got, err := BindOpenAIRequestTimezone(req, name)
		require.NoError(t, err)
		data, err := io.ReadAll(got.Body)
		require.NoError(t, err)
		require.NoError(t, got.Body.Close())
		require.Contains(t, gjson.GetBytes(data, "input.0.content.0.text").String(), name)
		require.Equal(t, name, got.Header.Get("X-Timezone"))
		require.Equal(t, int64(len(data)), got.ContentLength)
		second, err := readOpenAIWireBody(got.GetBody)
		require.NoError(t, err)
		require.Equal(t, data, second)
		require.Equal(t, saved, original)
		require.Equal(t, "UTC", req.Header.Get("X-Timezone"))
	}
	// A later transport owning a different body must not inherit old metadata.
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(`{"input":"new"}`)), nil }
	got, err := BindOpenAIRequestTimezone(req, "Asia/Tokyo")
	require.NoError(t, err)
	data, err := io.ReadAll(got.Body)
	require.NoError(t, err)
	require.NoError(t, got.Body.Close())
	require.JSONEq(t, `{"input":"new"}`, string(data))
}

func TestTimezoneFastPathEscapes(t *testing.T) {
	ctx := logger.IntoContext(t.Context(), zap.NewNop())
	account := &Account{Platform: PlatformOpenAI}
	raw := []byte(`{"tools":[{"type":"web_search","user_location":{"timezone":"UTC"}}]}`)
	out := normalizeOpenAIRequestLocaleTimezone(ctx, account, raw, "http", "Asia/Tokyo")
	require.Equal(t, "Asia/Tokyo", gjson.GetBytes(out, "tools.0.user_location.timezone").String())
	for _, escape := range []string{`time\u007aone`, `\u0074imezone`, `t\u0069mezone`} {
		require.True(t, mayRewriteOpenAITimezone([]byte(escape)))
	}
	big := []byte(`{"input":"` + strings.Repeat("ordinary text ", 10000) + `"}`)
	rewrite := normalizeOpenAIRequestLocaleTimezone(ctx, account, big, "http", "Asia/Tokyo")
	require.Same(t, &big[0], &rewrite[0])
	fromWire, err := readOpenAIWireBody(openAIWireGetBody(big))
	require.NoError(t, err)
	require.Same(t, &big[0], &fromWire[0])
}

func TestTimezoneMultipleLargeFieldRewritesMatchLegacyPath(t *testing.T) {
	texts := make([]string, 8)
	for i := range texts {
		texts[i] = "<environment_context><timezone>UTC</timezone><user_instructions>" + strings.Repeat("x", 128<<10) + "</user_instructions></environment_context>"
		if i%2 == 0 {
			texts[i] = strings.Replace(texts[i], "<user_instructions>", "<user_instructions>中文指令\n保留 <>& 与引号\"和反斜杠\\", 1)
		}
	}
	body := localeTestBody(texts, nil)
	original := bytes.Clone(body)
	got := normalizeOpenAIRequestLocaleTimezone(t.Context(), &Account{Platform: PlatformOpenAI}, body, "http", "Asia/Tokyo")
	want := legacyTimezoneJSONRewrite(body, "Asia/Tokyo")
	if !bytes.Equal(want, got) {
		t.Fatalf("rewritten bytes differ, want %d bytes and got %d bytes", len(want), len(got))
	}
	for i := range texts {
		path := "input.0.content." + strconv.Itoa(i) + ".text"
		require.Contains(t, gjson.GetBytes(got, path).String(), "<timezone>Asia/Tokyo</timezone>", path)
	}
	require.Equal(t, gjson.GetBytes(want, "tools.0.user_location.timezone").String(), gjson.GetBytes(got, "tools.0.user_location.timezone").String())
	require.Equal(t, original, body)
	require.Equal(t, "Asia/Tokyo", gjson.GetBytes(got, "tools.0.user_location.timezone").String())
}

func legacyTimezoneJSONRewrite(body []byte, timezone string) []byte {
	input := gjson.GetBytes(body, "input")
	if input.IsArray() {
		for inputIndex, item := range input.Array() {
			if item.Get("role").String() != "user" {
				continue
			}
			content := item.Get("content")
			path := "input." + strconv.Itoa(inputIndex) + ".content"
			rewrite := func(path string, value gjson.Result) {
				if value.Type != gjson.String {
					return
				}
				updated, _, reason := rewriteOpenAIRequestEnvironment(value.String(), timezone)
				if reason == "replaced" {
					body, _ = sjson.SetBytes(body, path, updated)
				}
			}
			if content.Type == gjson.String {
				rewrite(path, content)
			} else if content.IsArray() {
				for contentIndex, part := range content.Array() {
					if part.Get("type").String() == "input_text" {
						rewrite(path+"."+strconv.Itoa(contentIndex)+".text", part.Get("text"))
					}
				}
			}
		}
	}
	tools := gjson.GetBytes(body, "tools")
	if tools.IsArray() {
		for index, tool := range tools.Array() {
			kind := tool.Get("type").String()
			if kind != "web_search" && !strings.HasPrefix(kind, "web_search_") {
				continue
			}
			value := tool.Get("user_location.timezone")
			if value.Type == gjson.String && value.String() != timezone {
				body, _ = sjson.SetBytes(body, "tools."+strconv.Itoa(index)+".user_location.timezone", timezone)
			}
		}
	}
	return body
}

func BenchmarkTimezoneMultipleLargeFieldRewrites(b *testing.B) {
	texts := make([]string, 8)
	for i := range texts {
		texts[i] = "<environment_context><timezone>UTC</timezone><user_instructions>" + strings.Repeat("x", 128<<10) + "</user_instructions></environment_context>"
	}
	body := localeTestBody(texts, nil)
	ctx := logger.IntoContext(b.Context(), zap.NewNop())
	account := &Account{Platform: PlatformOpenAI}
	b.Run("legacy_multiple_body_copies", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			_ = legacyTimezoneJSONRewrite(body, "Asia/Tokyo")
		}
	})
	b.Run("single_span_edit", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			_ = normalizeOpenAIRequestLocaleTimezone(ctx, account, body, "http", "Asia/Tokyo")
		}
	})
}

func BenchmarkTimezoneWire(b *testing.B) {
	ctx := logger.IntoContext(b.Context(), zap.NewNop())
	account := &Account{Platform: PlatformOpenAI}
	for _, kib := range []int{512, 1331, 3072, 8192} {
		body := []byte(`{"input":[{"role":"user","content":[{"type":"input_text","text":"` + strings.Repeat("x", kib*1024) + `"}]}]}`)
		b.Run(fmt.Sprintf("%dKiB", kib), func(b *testing.B) {
			get := openAIWireGetBody(body)
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				buf, err := readOpenAIWireBody(get)
				if err != nil {
					b.Fatal(err)
				}
				out := normalizeOpenAIRequestLocaleTimezone(ctx, account, buf, "http", "Asia/Tokyo")
				if len(out) != len(body) {
					b.Fatal("unexpected rewrite")
				}
			}
		})
	}
}
