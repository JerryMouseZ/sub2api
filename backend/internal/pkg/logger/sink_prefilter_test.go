package logger

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// A sink without the optional component filter must still receive everything.
type referenceSink struct{ events []*LogEvent }

func (s *referenceSink) WriteLogEvent(e *LogEvent) { s.events = append(s.events, e) }

type componentGateSink struct{ referenceSink }

func (*componentGateSink) MayIndexInfoComponent(c string) bool {
	return strings.Contains(strings.ToLower(strings.TrimSpace(c)), "audit")
}

func TestComponentPrefilterOnlySkipsProvenUnindexedSinkEvents(t *testing.T) {
	old := loadSink()
	t.Cleanup(func() { SetSink(old) })
	inlined := zap.Inline(zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error {
		enc.AddString("component", "audit.inline")
		return nil
	}))
	for _, tc := range []struct {
		name          string
		level         zapcore.Level
		logger        string
		bound, fields []zap.Field
		forward       bool
	}{
		{"ordinary", zap.InfoLevel, "http", nil, []zap.Field{zap.String("request_id", "rid")}, false},
		{"debug", zap.DebugLevel, "http", nil, []zap.Field{zap.Int64("size", 42)}, false},
		{"audit-named", zap.InfoLevel, "audit.config", nil, nil, true},
		{"audit-override", zap.InfoLevel, "http", []zap.Field{zap.String("component", "http")}, []zap.Field{zap.String("component", " AUDIT.revision ")}, true},
		{"override-to-unindexed", zap.InfoLevel, "audit", []zap.Field{zap.String("component", "audit.bound")}, []zap.Field{zap.String("component", "http")}, false},
		{"empty-falls-back-to-name", zap.InfoLevel, "audit", []zap.Field{zap.String("component", "http")}, []zap.Field{zap.String("component", " ")}, true},
		{"non-string-selector-fallback", zap.InfoLevel, "http", nil, []zap.Field{zap.Int("component", 55)}, true},
		{"inline-may-change-component", zap.InfoLevel, "http", nil, []zap.Field{inlined}, true},
		{"namespaced-field-fallback", zap.InfoLevel, "", []zap.Field{zap.Namespace("ctx")}, []zap.Field{zap.String("component", "audit")}, true},
		{"warn-always-forwarded", zap.WarnLevel, "http", nil, nil, true},
		{"skip-flag-still-forwarded-for-final-filter", zap.InfoLevel, "audit", nil, []zap.Field{zap.Bool(OpsSystemLogSkipField, true)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var standard bytes.Buffer
			output := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&standard), zap.DebugLevel)
			log := zap.New(newSinkCore().Wrap(output)).Named(tc.logger).With(tc.bound...)
			send := func() { log.Check(tc.level, "test component filtering").Write(tc.fields...) }
			ref := &referenceSink{}
			SetSink(ref)
			send()
			require.Len(t, ref.events, 1)
			gated := &componentGateSink{}
			SetSink(gated)
			send()
			require.Equal(t, 2, strings.Count(standard.String(), "test component filtering"), "standard logs must be unaffected")
			if tc.forward {
				require.Len(t, gated.events, 1)
				require.Equal(t, ref.events[0].Component, gated.events[0].Component)
				require.Equal(t, ref.events[0].Fields, gated.events[0].Fields)
			} else {
				require.Empty(t, gated.events)
			}
		})
	}
}

type discardSink struct{}

func (discardSink) WriteLogEvent(*LogEvent) {}

type discardWithGate struct{ discardSink }

func (discardWithGate) MayIndexInfoComponent(string) bool { return false }

func BenchmarkSinkForwardFilteredInfo(b *testing.B) {
	old := loadSink()
	b.Cleanup(func() { SetSink(old) })
	core := &sinkCore{fields: []zap.Field{
		zap.String("component", "http"), zap.String("request_id", "fixture"), zap.String("client_request_id", "fixture"), zap.String("path", "/v1/chat/completions"), zap.String("method", "POST"),
		zap.String("component", "handler.openai_gateway.chat_completions"), zap.Int("key", 1), zap.Int64("user_id", 1),
	}}
	fields := []zap.Field{zap.Int64("api_key_id", 1), zap.String("model", "mock"), zap.Time("completed_at", time.Now()), zap.Bool("cached", false)}
	e := zapcore.Entry{Level: zap.InfoLevel, Time: time.Now(), Message: "fixture"}
	for _, test := range []struct {
		name string
		sink Sink
	}{{"legacy-map", discardSink{}}, {"plain-prefilter", discardWithGate{}}} {
		b.Run(test.name, func(b *testing.B) {
			SetSink(test.sink)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = core.Write(e, fields)
			}
		})
	}
}
