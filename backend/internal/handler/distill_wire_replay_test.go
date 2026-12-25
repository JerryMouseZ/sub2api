//go:build unit

package handler

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/pprof"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc/test/bufconn"
)

const distillPath = "/v1/chat/completions"

type distillConfig struct {
	bind, upstream, profile, mode, regime, account string
	concurrency                                    int
	duration                                       time.Duration
	drainOnly                                      bool
	wireLimit                                      float64
	memory                                         bool // separate contract test only
	sharedW2                                       bool // opt in to contention across workers during timed replay
}

// W2 expects a deterministic number of switches. Keep cooldown state local
// to each sequential worker unless explicitly measuring shared-pool contention.
func (c distillConfig) isolateWorkers() bool {
	return c.regime == "W2" && !c.sharedW2
}

type distillFixture struct {
	body               []byte
	stream, compressed bool
	reply              string
}

func distillSize(rank int) int {
	// Nearest-rank knots in decimal KB. Skew within each interval toward its lower end.
	lo, k := 0, 100
	for _, pt := range [][2]int{{10, 374}, {25, 643}, {50, 1270}, {75, 1910}, {90, 2520}, {95, 2920}, {99, 3920}, {100, 4200}} {
		if rank <= pt[0] {
			n, d := rank-lo, pt[0]-lo
			return 1000*k + 1000*(pt[1]-k)*n*(5*d+3*n)/(8*d*d)
		}
		lo, k = pt[0], pt[1]
	}
	panic("invalid rank")
}

func distillPool(t *testing.T, c distillConfig) []distillFixture {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	defer enc.Close()
	count := 100
	if c.duration == 0 {
		count = 4
		if c.regime == "W2" {
			count = 100
		}
	}
	pool := make([]distillFixture, count)
	jsonIndex := 0
	for i := range pool {
		f := &pool[i]
		size := distillSize((37*i+49)%100 + 1)
		f.stream = (i*71+13)%100 < 32
		f.compressed = i*43%100 < 35
		if c.duration == 0 {
			size = 8192
			f.stream = i%4 >= 2
			f.compressed = i%2 == 1
		}
		f.compressed = f.compressed || c.mode == "C"
		optional := ""
		if i%3 != 1 {
			optional = fmt.Sprintf(`,"prompt_cache_key":"synthetic-%03d"`, i)
		}
		if i%2 == 0 {
			optional += `,"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object","properties":{"station":{"type":"string"}}}}}]`
		}
		head := fmt.Sprintf(`{"model":"gpt-5.4","stream":%t,"stream_options":{"include_usage":true}%s,"messages":[{"role":"system","content":"Analyze synthetic station records."},{"role":"user","content":"<environment_context>\n<timezone>Asia/Singapore</timezone>\n</environment_context>"},{"role":"assistant","content":"Send the readings."},{"role":"user","content":"`, f.stream, optional)
		if !f.stream {
			head = strings.Replace(head, `,"stream_options":{"include_usage":true}`, "", 1)
		}
		tail := ` Summarize the outliers."}]}`
		p := make([]byte, size)
		copy(p, head)
		copy(p[size-len(tail):], tail)
		const line = "Station 000 at 00:00 reported 00.00 units, variance 0.00. "
		seed := uint32(123 + i)
		for j := len(head); j < size-len(tail); j++ {
			ch := line[(j-len(head))%len(line)]
			if ch == '0' {
				seed = 1664525*seed + 1013904223
				ch += byte(seed>>24) % 10
			}
			p[j] = ch
		}
		f.body = p
		if f.compressed {
			f.body = enc.EncodeAll(p, nil)
		}
		// 52 small and 16 large completions per 68 JSON replies.
		n := 324
		if !f.stream {
			if jsonIndex%4 == 0 && jsonIndex < 64 {
				n = 48900
			}
			jsonIndex++
		}
		f.reply = "summary " + strings.Repeat("x", n)
	}
	return pool
}

type distillBilling struct {
	service.UsageBillingRepository
	mu      sync.Mutex
	records map[string]int
}

func (b *distillBilling) Apply(_ context.Context, cmd *service.UsageBillingCommand) (*service.UsageBillingApplyResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.records[cmd.RequestID]++
	return &service.UsageBillingApplyResult{Applied: true}, nil
}

// Count HTTP bytes, including headers and chunk framing, at the gateway boundary.
// One byte bucket per direction, shared across both gateway connections and
// all workers. next tracks reservations, with at most 32 KiB of idle credit.
type distillDirection struct {
	atomic.Int64
	bytesPerSec float64
	mu          sync.Mutex
	next        time.Time
}

func (d *distillDirection) accountBytes(n int) {
	d.Add(int64(n))
	if d.bytesPerSec == 0 || n == 0 {
		return
	}
	d.mu.Lock()
	now := time.Now()
	floor := now.Add(-time.Duration((32 << 10) * 1e9 / d.bytesPerSec))
	if d.next.Before(floor) {
		d.next = floor
	}
	d.next = d.next.Add(time.Duration(float64(n) * 1e9 / d.bytesPerSec))
	delay := d.next.Sub(now)
	d.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
}

type distillConn struct {
	net.Conn
	rx, tx *distillDirection
}

func (c distillConn) Read(p []byte) (int, error) {
	n, e := c.Conn.Read(p)
	c.rx.accountBytes(n)
	return n, e
}

func (c distillConn) Write(p []byte) (int, error) {
	n, e := c.Conn.Write(p)
	c.tx.accountBytes(n)
	return n, e
}

type distillListener struct {
	net.Listener
	rx, tx *distillDirection
}

func (l distillListener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e != nil {
		return nil, e
	}
	return distillConn{c, l.rx, l.tx}, nil
}

type distillReplay struct {
	service.HTTPUpstream
	distillConfig
	ingress                           *http.Server
	pool                              []distillFixture
	rx, tx                            distillDirection
	limited, switched, canceled, seen atomic.Int64
	first                             sync.Map
	cancels                           sync.Map
	upstreamClient                    *http.Client
	upstreamHost                      string
	billing                           distillBilling
}

func (d *distillReplay) serve(t *testing.T, addr string, h http.Handler, ingress bool) (string, *http.Client) {
	var l net.Listener
	tr := &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: d.concurrency}
	host := "fixture.invalid"
	if d.memory {
		b := bufconn.Listen(65536)
		l = b
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return b.DialContext(ctx) }
	} else {
		var err error
		l, err = net.Listen("tcp", addr)
		require.NoError(t, err)
		host = l.Addr().String()
	}
	if ingress {
		l = distillListener{l, &d.rx, &d.tx}
	} else {
		dial := tr.DialContext
		if dial == nil {
			dial = (&net.Dialer{}).DialContext
		}
		tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, e := dial(ctx, network, address)
			if e != nil {
				return nil, e
			}
			return distillConn{conn, &d.rx, &d.tx}, nil
		}
	}
	srv := &http.Server{Handler: h}
	if ingress {
		d.ingress = srv
	}
	go srv.Serve(l)
	t.Cleanup(func() { tr.CloseIdleConnections(); srv.Close() })
	return host, &http.Client{Transport: tr, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// Redirect even the fixed OAuth endpoint exclusively to the fixture listener.
// Modes B/C model compression at this transport boundary.
func (d *distillReplay) Do(r *http.Request, _ string, account int64, _ int) (*http.Response, error) {
	r, err := service.BindOpenAIRequestTimezone(r, "")
	if err != nil {
		return nil, err
	}
	req := r.Clone(r.Context())
	req.URL.Scheme = "http"
	req.URL.Host = d.upstreamHost
	req.Host = d.upstreamHost
	req.Header.Del("Authorization")
	req.Header.Set("X-Fixture-ID", fmt.Sprint(r.Context().Value(ctxkey.ClientRequestID)))
	req.Header.Set("X-Fixture-Account", strconv.FormatInt(account, 10))
	if d.mode != "A" {
		defer r.Body.Close()
		var buf bytes.Buffer
		z, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
		if err != nil {
			return nil, err
		}
		if _, err = io.Copy(z, r.Body); err != nil {
			return nil, err
		}
		if err = z.Close(); err != nil {
			return nil, err
		}
		req.Header.Set("Content-Encoding", "gzip")
		req.Body = io.NopCloser(&buf)
		req.ContentLength = int64(buf.Len())
		req.GetBody = nil
	}
	return d.upstreamClient.Do(req)
}

var distillScratch = sync.Pool{New: func() any { return new([32 << 10]byte) }}

// Hide io.Discard.ReadFrom so CopyBuffer uses the supplied scratch space.
var distillSink = &struct{ io.Writer }{io.Discard}

func distillDrain(body io.Reader) (int64, error) {
	buf, ok := distillScratch.Get().(*[32 << 10]byte)
	if !ok {
		panic("invalid distill scratch buffer")
	}
	n, err := io.CopyBuffer(distillSink, body, buf[:])
	distillScratch.Put(buf)
	return n, err
}

func (d *distillReplay) fixture(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("X-Fixture-ID")
	i, err := strconv.Atoi(id)
	if err != nil || i < 0 {
		http.Error(w, "missing fixture ID", 400)
		return
	}
	f := d.pool[i%len(d.pool)]
	oauth := d.account == "oauth"
	field := "messages"
	path := distillPath
	if oauth {
		field = "input"
		path = "/responses"
	}
	if (d.mode == "A" && r.Header.Get("Content-Encoding") != "") || !strings.HasSuffix(r.URL.Path, path) {
		http.Error(w, "unexpected upstream payload "+r.URL.Path, 400)
		return
	}
	if d.drainOnly {
		n, err := distillDrain(r.Body)
		if err != nil || n == 0 || (r.ContentLength >= 0 && n != r.ContentLength) {
			http.Error(w, "incomplete upstream payload", 400)
			return
		}
	} else {
		var rd io.Reader = r.Body
		if d.mode != "A" {
			gz, err := gzip.NewReader(rd)
			if err != nil {
				http.Error(w, "gzip", 400)
				return
			}
			defer gz.Close()
			rd = gz
		}
		raw, err := io.ReadAll(rd)
		if err != nil || !gjson.GetBytes(raw, field).IsArray() || !bytes.Contains(raw, []byte("Summarize the outliers.")) || gjson.GetBytes(raw, "stream").Bool() != (oauth || f.stream) {
			http.Error(w, "unexpected upstream payload "+r.URL.Path, 400)
			return
		}
	}
	d.seen.Add(1)
	if d.regime == "W2" {
		// The unspecified 6% exhaust the failover budget with persistent 429s.
		bucket := i * 53 % 100
		switch {
		case bucket < 44:
		case bucket < 82 || bucket >= 94:
			a := r.Header.Get("X-Fixture-Account")
			first, loaded := d.first.LoadOrStore(id, a)
			if !loaded || first == a || bucket >= 94 {
				d.limited.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(429)
				io.WriteString(w, `{"error":{"type":"usage_limit_reached","message":"synthetic rate limit"}}`)
				return
			}
			d.switched.Add(1)
		case bucket < 92:
			time.Sleep(50 * time.Millisecond)
		default:
			if cancel, ok := d.cancels.Load(id); ok {
				cancel.(context.CancelFunc)()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(100 * time.Millisecond):
			}
			w.WriteHeader(499)
			return
		}
	}
	w.Header().Set("X-Request-Id", "resp_"+id)

	if !oauth && !f.stream {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, distillJSONReply(id, f.reply))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	send := func(data string) { fmt.Fprintf(w, "data: %s\n\n", data); w.(http.Flusher).Flush() }
	if oauth {
		send(fmt.Sprintf(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"%s"}`, f.reply))
		send(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%s","object":"response","status":"completed","model":"gpt-5.4","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"%s"}]}],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}`, id, f.reply))
	} else {
		prefix := fmt.Sprintf(`{"id":"chatcmpl_%s","object":"chat.completion.chunk","model":"gpt-5.4",`, id)
		send(prefix + `"choices":[{"index":0,"delta":{"role":"assistant","content":"` + f.reply + `"},"finish_reason":null}]}`)
		send(prefix + `"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
		send(prefix + `"choices":[],"usage":` + distillUsage + "}")
	}
	send("[DONE]")
}

func (d *distillReplay) router(t *testing.T) http.Handler {
	cfg := &config.Config{}
	cfg.Default.RateMultiplier = 1
	cfg.Gateway.MaxBodySize = 8 << 20
	cfg.Gateway.TextMaxBodySize = 8 << 20
	repo := &openAIImagesFailoverAccountRepo{}
	for id := int64(1); id <= 3; id++ {
		a := service.Account{ID: id, Platform: service.PlatformOpenAI, Type: d.account, Status: service.StatusActive, Schedulable: true, Priority: int(id), Concurrency: d.concurrency, GroupIDs: []int64{1},
			Extra:       map[string]any{"openai_request_timezone": "America/Chicago", "openai_responses_supported": false},
			Credentials: map[string]any{"api_key": "synthetic", "access_token": "synthetic", "chatgpt_account_id": fmt.Sprint(id)}}
		repo.accounts = append(repo.accounts, a)
	}
	acquire := func(context.Context, int64, int, string) (bool, error) { return true, nil }
	slots := service.NewConcurrencyService(&concurrencyCacheMock{acquireUserSlotFn: acquire, acquireAccountSlotFn: acquire})
	cache := service.NewBillingCacheService(newHandlerInflightCache(1e9), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)
	settings := service.NewSettingService(&staticHandlerSettingRepo{values: map[string]string{
		service.SettingKeyOpenAIRequestTimezoneEnabled: "true",
		service.SettingKeyOpenAIRequestTimezoneAuto:    "false",
	}}, cfg)
	gw := service.NewOpenAIGatewayService(repo, nil, &openAIWSUsageHandlerUsageLogRepoStub{}, &d.billing, nil, nil, nil, nil, cfg, nil, slots, service.NewBillingService(cfg, nil), nil, nil, d, &service.DeferredService{}, nil, nil, nil, nil, nil, settings, nil)
	t.Cleanup(gw.StopOpenAICodexTicketHarvester)
	t.Cleanup(gw.CloseOpenAIWSPool)
	h := NewOpenAIGatewayHandler(gw, slots, cache, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg)
	h.maxAccountSwitches = 2
	router := gin.New()
	router.POST(distillPath, func(c *gin.Context) {
		g := &service.Group{ID: 1, Platform: service.PlatformOpenAI, Status: service.StatusActive, Hydrated: true, RateMultiplier: 1}
		k := &service.APIKey{ID: 2, UserID: 3, GroupID: &g.ID, Group: g, User: &service.User{ID: 3, Status: service.StatusActive, Balance: 1e9}, AllowLongContext: os.Getenv("DISTILL_REPLAY_RESTRICTED_KEY") != "1"}
		c.Set(string(middleware.ContextKeyAPIKey), k)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 3, Concurrency: d.concurrency})
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.ClientRequestID, c.GetHeader("X-Fixture-ID")))
	}, middleware.ClientRequestID(), h.ChatCompletions)
	return router
}

func distillValidate(f distillFixture, ct string, body []byte) bool {
	if !f.stream {
		return strings.HasPrefix(ct, "application/json") && json.Valid(body) && gjson.GetBytes(body, "choices.0.message.content").String() == f.reply && gjson.GetBytes(body, "usage.total_tokens").Int() == 12
	}
	if !strings.HasPrefix(ct, "text/event-stream") || !bytes.HasSuffix(bytes.TrimSpace(body), []byte("data: [DONE]")) {
		return false
	}
	var content strings.Builder
	usage := false
	for _, line := range strings.Split(string(body), "\n") {
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(line[5:])
		if data == "[DONE]" {
			break
		}
		if !gjson.Valid(data) {
			return false
		}
		content.WriteString(gjson.Get(data, "choices.0.delta.content").String())
		usage = usage || gjson.Get(data, "usage.total_tokens").Int() == 12
	}
	return usage && content.String() == f.reply
}

type distillStats struct {
	sync.Mutex
	latency                            []time.Duration
	expected                           map[string]bool
	limited, other, unexpected, errors int
}

func (d *distillReplay) request(t *testing.T, client *http.Client, url string, i, lane int, s *distillStats) {
	id := strconv.Itoa(i)
	f := d.pool[i%len(d.pool)]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer d.first.Delete(id)
	bucket := i * 53 % 100
	abort := d.regime == "W2" && bucket >= 92 && bucket < 94
	if abort {
		d.cancels.Store(id, cancel)
		defer d.cancels.Delete(id)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(f.body))
	if err != nil {
		t.Error(err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fixture-ID", id)
	if d.isolateWorkers() {
		req.Header.Set("X-Fixture-Lane", strconv.Itoa(lane))
	}
	req.Header.Set("X-Timezone", "Asia/Singapore")
	if f.compressed {
		req.Header.Set("Content-Encoding", "zstd")
	}
	start := time.Now()
	res, err := client.Do(req)
	var body []byte
	if err == nil {
		body, err = io.ReadAll(res.Body)
		res.Body.Close()
	}
	elapsed := time.Since(start)
	s.Lock()
	defer s.Unlock()
	s.latency = append(s.latency, elapsed)
	switch {
	case err != nil:
		if abort && ctx.Err() == context.Canceled {
			d.canceled.Add(1)
			s.other++
			return
		}
		s.errors++
		if s.errors == 1 {
			t.Errorf("client %s: %v", id, err)
		}
	case res.StatusCode == 429:
		s.limited++
	case res.StatusCode != 200:
		s.other++
		s.unexpected++
		if s.unexpected <= 3 {
			t.Errorf("fixture %s (bucket %d): status %d: %.400s", id, bucket, res.StatusCode, body)
		}
	default:
		s.expected[service.ClientUsageRequestID(id)] = true
		if !distillValidate(f, res.Header.Get("Content-Type"), body) {
			s.errors++
			if s.errors == 1 {
				t.Errorf("invalid reply stream=%v: %.600s", f.stream, body)
			}
		}
	}
}

func TestDistillWireLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst = 32 << 10
		rx, tx := &distillDirection{bytesPerSec: 118.6e6}, &distillDirection{bytesPerSec: 118.6e6}
		start := time.Now()
		var wg sync.WaitGroup
		for _, direction := range []*distillDirection{rx, tx} {
			direction.accountBytes(burst)
			for range 2 {
				wg.Go(func() { direction.accountBytes(59_300_000) })
			}
		}
		wg.Wait()
		require.Equal(t, time.Second, time.Since(start))
		require.Equal(t, int64(118_600_000+burst), rx.Load())
		require.Equal(t, rx.Load(), tx.Load())
	})
}

func TestDistillFixtureDrain(t *testing.T) {
	d := &distillReplay{distillConfig: distillConfig{mode: "A", account: "apikey"}, pool: []distillFixture{{reply: "one"}, {stream: true, reply: "two"}}}
	payload := strings.Repeat("x", 2*(32<<10)+1)
	send := func(i int, extra int64) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, distillPath, strings.NewReader(payload))
		r.Header.Set("X-Fixture-ID", strconv.Itoa(i))
		r.ContentLength += extra
		w := httptest.NewRecorder()
		d.fixture(w, r)
		return w
	}
	require.Equal(t, http.StatusBadRequest, send(0, 0).Code)
	d.drainOnly = true
	require.Equal(t, http.StatusBadRequest, send(0, 1).Code)
	for i, f := range d.pool {
		w := send(i, 0)
		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, distillValidate(f, w.Header().Get("Content-Type"), w.Body.Bytes()))
	}
	require.Equal(t, int64(2), d.seen.Load())
}

func BenchmarkDistillDrain(b *testing.B) {
	payload := make([]byte, 1370000)
	reader := bytes.NewReader(payload)
	// Match an HTTP body without bytes.Reader's WriteTo shortcut.
	body := &struct{ io.Reader }{reader}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		reader.Reset(payload)
		if n, err := distillDrain(body); err != nil || n != int64(len(payload)) {
			b.Fatalf("drained %d bytes, err %v", n, err)
		}
	}
}

func TestDistillWireReplaySmoke(t *testing.T) {
	start := time.Now()
	for _, account := range []string{"oauth", "apikey"} {
		t.Run(account, func(t *testing.T) {
			distillRun(t, distillConfig{bind: "127.0.0.1:0", upstream: "127.0.0.1:0", concurrency: 2, mode: "A", regime: "W1", account: account})
		})
	}
	require.Less(t, time.Since(start), 2*time.Second)
}

// This additional contract test never substitutes for the TCP smoke test.
func TestDistillGatewayContract(t *testing.T) {
	for _, account := range []string{"oauth", "apikey"} {
		t.Run(account, func(t *testing.T) {
			for _, mode := range []string{"A", "B"} {
				distillRun(t, distillConfig{memory: true, concurrency: 2, mode: mode, regime: "W1", account: account})
			}
		})
	}
}

// W2 cancels requests while reusing HTTP connections. Use the same loopback
// sockets as the timed replay so net/http deadline resets and disconnects
// have TCP semantics. Keep the 100-request distribution and exact assertions.
func TestDistillW2Contract(t *testing.T) {
	for _, account := range []string{"apikey", "oauth"} {
		t.Run(account, func(t *testing.T) {
			distillRun(t, distillConfig{bind: "127.0.0.1:0", upstream: "127.0.0.1:0", concurrency: 8, mode: "C", regime: "W2", account: account})
		})
	}
}

func TestDistillReplayWorkerIsolation(t *testing.T) {
	c := distillConfig{regime: "W1", duration: time.Second}
	require.False(t, c.isolateWorkers())
	c.regime = "W2"
	require.True(t, c.isolateWorkers())
	c.sharedW2 = true
	require.False(t, c.isolateWorkers())
}

func TestDistillWireReplay(t *testing.T) {
	if os.Getenv("DISTILL_REPLAY_ENABLE") != "1" {
		t.Skip("set DISTILL_REPLAY_ENABLE=1")
	}
	env := func(name, def string) string {
		if v := os.Getenv("DISTILL_REPLAY_" + name); v != "" {
			return v
		}
		return def
	}
	dur, err := time.ParseDuration(env("DURATION", "15s"))
	require.NoError(t, err)
	require.Positive(t, dur)
	n, err := strconv.Atoi(env("CONCURRENCY", "64"))
	require.NoError(t, err)
	require.Positive(t, n)
	c := distillConfig{bind: env("BIND_ADDR", "127.0.0.1:0"), upstream: env("UPSTREAM_ADDR", "127.0.0.1:0"), profile: env("PPROF_ADDR", ""), mode: env("MODE", "A"), regime: env("REGIME", "W1"), account: env("ACCOUNT_TYPE", "oauth"), duration: dur, concurrency: n}
	// Shared mode deliberately keeps the same strict checks so contention
	// remains visible as failed switches rather than being counted as success.
	shared := env("SHARED_W2", "0")
	require.Contains(t, []string{"0", "1"}, shared)
	c.sharedW2 = shared == "1"
	require.False(t, c.sharedW2 && c.regime != "W2", "SHARED_W2 requires W2")
	c.drainOnly = os.Getenv("DISTILL_REPLAY_VALIDATE_UPSTREAM") != "1"
	c.wireLimit, err = strconv.ParseFloat(env("WIRE_LIMIT_MBPS", "0"), 64)
	require.NoError(t, err)
	require.True(t, c.wireLimit >= 0 && !math.IsInf(c.wireLimit*1e6, 0), "expected finite nonnegative MB/s")
	require.Contains(t, []string{"A", "B", "C"}, c.mode)
	require.Contains(t, []string{"W1", "W2"}, c.regime)
	require.Contains(t, []string{"oauth", "apikey"}, c.account)
	distillRun(t, c)
}

func distillRun(t *testing.T, c distillConfig) {
	gin.SetMode(gin.TestMode)
	d := &distillReplay{distillConfig: c, pool: distillPool(t, c)}
	d.rx.bytesPerSec, d.tx.bytesPerSec = c.wireLimit*1e6, c.wireLimit*1e6
	d.upstreamHost, d.upstreamClient = d.serve(t, c.upstream, http.HandlerFunc(d.fixture), false)
	d.billing.records = make(map[string]int)
	handler := d.router(t)
	if c.isolateWorkers() {
		// Use the same isolation for contract and timed runs. A quota 429
		// can otherwise block a different worker between selection and send.
		// See TestInitialAdmissionCooldownAfter429KeepsRateLimit.
		workers := make([]http.Handler, c.concurrency)
		workers[0] = handler
		for i := 1; i < len(workers); i++ {
			workers[i] = d.router(t)
		}
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			worker, err := strconv.Atoi(r.Header.Get("X-Fixture-Lane"))
			if err != nil || worker < 0 || worker >= len(workers) {
				http.Error(w, "invalid fixture worker", http.StatusBadRequest)
				return
			}
			workers[worker].ServeHTTP(w, r)
		})
	}
	host, client := d.serve(t, c.bind, handler, true)
	if c.profile != "" {
		l, err := net.Listen("tcp", c.profile)
		require.NoError(t, err)
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		srv := &http.Server{Handler: mux}
		go srv.Serve(l)
		defer srv.Close()
	}
	s := &distillStats{expected: make(map[string]bool)}
	var before, after runtime.MemStats
	var next atomic.Int64
	var wg sync.WaitGroup
	runtime.ReadMemStats(&before)
	cpuStart := distillCPUSeconds(t)
	start := time.Now()
	for lane := range c.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c.duration == 0 || time.Since(start) < c.duration {
				i := int(next.Add(1) - 1)
				if c.duration == 0 && i >= len(d.pool) {
					return
				}
				d.request(t, client, "http://"+host+distillPath, i, lane, s)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	cores := (distillCPUSeconds(t) - cpuStart) / elapsed
	// Drop idle/speculative transport connections before waiting for handlers.
	// Shutdown can take >5s for a StateNew dial (the standard net/http
	// grace period). This drain is outside the timed portion of the run.
	client.CloseIdleConnections()
	d.upstreamClient.CloseIdleConnections()
	drain, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	require.NoError(t, d.ingress.Shutdown(drain))
	runtime.ReadMemStats(&after)
	d.billing.mu.Lock()
	defer d.billing.mu.Unlock()
	n := len(s.latency)
	require.Positive(t, n)
	ok := len(s.expected)
	recorded, mismatch := 0, ok
	for id, count := range d.billing.records {
		recorded += count
		mismatch += count
		if s.expected[id] {
			mismatch -= 2
		}
	}
	sort.Slice(s.latency, func(i, j int) bool { return s.latency[i] < s.latency[j] })
	pct := func(p int) float64 { return float64(s.latency[(p*n-1)/100]) / 1e6 }
	rx, tx := float64(d.rx.Load())/1e6/elapsed, float64(d.tx.Load())/1e6/elapsed
	if c.duration > 0 {
		metrics := map[string]any{
			"cpu_cores_utilized": cores, "cpu_pct_of_host": cores / float64(runtime.NumCPU()) * 100,
			"wire_limit_mbps": c.wireLimit, "validate_upstream": !c.drainOnly,
			"isolated_worker_pools": c.isolateWorkers(),
			"mode":                  c.mode, "regime": c.regime, "account_type": c.account, "duration_sec": elapsed, "total_requests": n, "ok_200": ok, "status_429": s.limited, "status_other": s.other, "errors": s.errors,
			"upstream_429": d.limited.Load(), "failovers": d.switched.Load(), "client_499": d.canceled.Load(),
			"success_tps": float64(ok) / elapsed, "unexpected_status": s.unexpected, "tps": float64(n) / elapsed, "rx_mb_per_sec": rx, "tx_mb_per_sec": tx, "total_wire_mb_per_sec": rx + tx,
			"latency_p50_ms": pct(50), "latency_p95_ms": pct(95), "latency_p99_ms": pct(99),
			"alloc_mb_per_req": float64(after.TotalAlloc-before.TotalAlloc) / 1e6 / float64(n), "allocs_per_req": float64(after.Mallocs-before.Mallocs) / float64(n),
			"gc_count": after.NumGC - before.NumGC, "gc_cpu_fraction": after.GCCPUFraction, "heap_inuse_mb": float64(after.HeapInuse) / 1e6,
			"billing_recorded_count": recorded, "billing_expected_200_count": ok, "billing_mismatch_count": mismatch}
		line, err := json.Marshal(metrics)
		require.NoError(t, err)
		fmt.Printf("%s/%s %d requests, %.2f TPS, %.2f MB/s, p95 %.2f ms, billed %d/%d\nDISTILL_METRICS_JSON:%s\n", c.mode, c.regime, n, float64(n)/elapsed, rx+tx, pct(95), recorded, ok, line)
	}
	require.Zero(t, s.errors)
	require.Zero(t, s.unexpected)
	require.Zero(t, mismatch)
	require.Equal(t, ok, recorded)
	require.Positive(t, ok)
	if c.regime == "W1" {
		require.Equal(t, n, ok)
		require.Equal(t, int64(n), d.seen.Load())
	}
	if c.regime == "W2" {
		var failovers, cancels, limits int64
		for i := 0; i < n; i++ {
			switch x := i * 53 % 100; {
			case x >= 94:
				limits++
			case x >= 92:
				cancels++
			case x >= 44 && x < 82:
				failovers++
			}
		}
		require.Equal(t, failovers, d.switched.Load())
		require.Equal(t, cancels, d.canceled.Load())
		require.Equal(t, int(limits), s.limited)
		require.Equal(t, n-int(cancels+limits), ok)
	}
	if c.duration == 0 {
		require.Equal(t, len(d.pool), n)
	}
}

// Validate the precompressed corpus independently of transport and timing.
func TestDistillReplayDistribution(t *testing.T) {
	if os.Getenv("DISTILL_REPLAY_ENABLE") != "1" {
		t.Skip("set DISTILL_REPLAY_ENABLE=1")
	}
	pool := distillPool(t, distillConfig{duration: time.Second, mode: "A"})
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	require.NoError(t, err)
	defer dec.Close()
	var sizes, replies []int
	compressed, total, replyBytes := 0, 0, 0
	for _, f := range pool {
		body := f.body
		if f.compressed {
			compressed++
			body, err = dec.DecodeAll(body, nil)
			require.NoError(t, err)
		}
		require.True(t, json.Valid(body))
		require.Equal(t, f.stream, gjson.GetBytes(body, "stream").Bool())
		require.Equal(t, int64(4), gjson.GetBytes(body, "messages.#").Int())
		sizes = append(sizes, len(body))
		total += len(body)
		if !f.stream {
			n := len(distillJSONReply("42", f.reply))
			replies = append(replies, n)
			replyBytes += n
		}
	}
	sort.Ints(sizes)
	sort.Ints(replies)
	require.Equal(t, 35, compressed)
	require.Len(t, replies, 68)
	for rank, kb := range map[int]int{10: 374, 25: 643, 50: 1270, 75: 1910, 90: 2520, 95: 2920, 99: 3920} {
		require.Equal(t, kb*1000, sizes[rank-1])
	}
	require.InDelta(t, 1370000, total/len(pool), 15000)
	require.InDelta(t, 569, replies[33], 10)
	require.InDelta(t, 12000, replyBytes/len(replies), 200)
	t.Logf("request mean %d B, zstd %d/100, SSE %d/100, JSON median %d B, mean %d B", total/len(pool), compressed, len(pool)-len(replies), replies[33], replyBytes/len(replies))
}

const distillUsage = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}`

func distillJSONReply(id, reply string) string {
	return fmt.Sprintf(`{"id":"chatcmpl_%s","object":"chat.completion","created":1,"model":"gpt-5.4","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],"usage":%s}`, id, reply, distillUsage)
}
