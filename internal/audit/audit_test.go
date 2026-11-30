package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/trace"
)

func TestWriteDeny(t *testing.T) {
	var buf bytes.Buffer
	l := New(noop.NewLoggerProvider())
	l.log = slog.New(slog.NewJSONHandler(&buf, nil))
	done := make(chan struct{})

	go func() {
		l.Run()
		close(done)
	}()

	l.Write(Record{
		Conn:     7,
		Agent:    "-",
		Op:       "DELETE",
		Tables:   []string{"users"},
		Route:    RouteNone,
		Decision: DecisionDeny,
		Reason:   "operation not allowed for this agent: DELETE",
		SQLState: "42501",
		Duration: 1500 * time.Microsecond,
		Rows:     0,
	})

	l.Close()
	<-done

	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["decision"] != DecisionDeny || got["sqlstate"] != "42501" || got["route"] != RouteNone {
		t.Fatalf("line = %s", buf.Bytes())
	}
	if shards, ok := got["shards"].([]any); !ok || len(shards) != 0 {
		t.Fatalf("shards = %#v, want []", got["shards"])
	}
}

func TestWriteSetsTimestamp(t *testing.T) {
	var buf bytes.Buffer
	l := New(noop.NewLoggerProvider())
	l.log = slog.New(slog.NewJSONHandler(&buf, nil))
	done := make(chan struct{})

	go func() {
		l.Run()
		close(done)
	}()

	before := time.Now()
	l.Write(Record{Decision: DecisionAllow})
	after := time.Now()
	l.Close()
	<-done

	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	ts, err := time.Parse(time.RFC3339Nano, got["time"].(string))
	if err != nil {
		t.Fatal(err)
	}
	if ts.Before(before) || ts.After(after) {
		t.Errorf("time = %s, want between %s and %s", ts, before, after)
	}
}

func TestWriteBlocksWhenFull(t *testing.T) {
	l := New(noop.NewLoggerProvider())
	l.log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	for range cap(l.ch) {
		l.Write(Record{})
	}

	done := make(chan struct{})
	go func() {
		l.Write(Record{Conn: 999})
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("write did not block")
	case <-time.After(50 * time.Millisecond):
	}

	go l.Run()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("write still blocked after the reader started")
	}
	l.Close()
}

// memExporter keeps exported records for the test to inspect. Records are
// cloned because the SDK may reuse the slice after Export returns.
type memExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *memExporter) Export(_ context.Context, rs []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, r := range rs {
		e.records = append(e.records, r.Clone())
	}

	return nil
}

func (e *memExporter) Shutdown(context.Context) error   { return nil }
func (e *memExporter) ForceFlush(context.Context) error { return nil }

func TestExportOTel(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	spanID, _ := trace.SpanIDFromHex("0102030405060708")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})

	var buf bytes.Buffer

	exp := &memExporter{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	l := New(lp)
	l.log = slog.New(slog.NewJSONHandler(&buf, nil))

	done := make(chan struct{})
	go func() {
		l.Run()
		close(done)
	}()

	timestamp := time.Date(2026, 11, 30, 12, 0, 0, 123456789, time.UTC)
	l.Write(Record{
		Conn:        7,
		Agent:       "reporting-bot",
		Op:          "DELETE",
		Tables:      []string{"users"},
		Route:       RouteNone,
		Decision:    DecisionDeny,
		Reason:      "operation not allowed for this agent: DELETE",
		SQLState:    "42501",
		Timestamp:   timestamp,
		Duration:    1500 * time.Microsecond,
		SQL:         "DELETE FROM users WHERE id = $1",
		SpanContext: sc,
	})
	l.Close()
	<-done

	if len(exp.records) != 1 {
		t.Fatalf("exported %d records, want 1", len(exp.records))
	}
	rec := exp.records[0]

	if rec.TraceID() != traceID || rec.SpanID() != spanID {
		t.Errorf("trace = %s/%s, want %s/%s", rec.TraceID(), rec.SpanID(), traceID, spanID)
	}
	if rec.Body().AsString() != "audit" || rec.Severity() != otellog.SeverityInfo {
		t.Errorf("body = %v, severity = %v", rec.Body(), rec.Severity())
	}
	if !rec.Timestamp().Equal(timestamp) {
		t.Errorf("timestamp = %s, want %s", rec.Timestamp(), timestamp)
	}
	if rec.ObservedTimestamp().IsZero() {
		t.Error("observed timestamp not set")
	}

	got := map[string]attribute.Value{}
	rec.WalkAttributes(func(kv attribute.KeyValue) bool {
		got[string(kv.Key)] = kv.Value
		return true
	})

	tests := []struct {
		key  string
		want attribute.Value
	}{
		{"conn", attribute.Int64Value(7)},
		{"agent", attribute.StringValue("reporting-bot")},
		{"op", attribute.StringValue("DELETE")},
		{"tables", attribute.StringSliceValue([]string{"users"})},
		{"shards", attribute.StringSliceValue([]string{})}, // empty, not missing
		{"route", attribute.StringValue(RouteNone)},
		{"decision", attribute.StringValue(DecisionDeny)},
		{"reason", attribute.StringValue("operation not allowed for this agent: DELETE")},
		{"sqlstate", attribute.StringValue("42501")},
		{"duration_ms", attribute.Int64Value(1)}, // whole ms, 1.5ms truncates
		{"rows", attribute.Int64Value(0)},
		{"sql", attribute.StringValue("DELETE FROM users WHERE id = $1")},
		{"fingerprint", attribute.StringValue("")},
	}
	for _, tt := range tests {
		v, ok := got[tt.key]
		if !ok {
			t.Errorf("%s: missing", tt.key)
			continue
		}
		if v.Type() != tt.want.Type() || v.String() != tt.want.String() {
			t.Errorf("%s = %s(%s), want %s(%s)", tt.key, v.Type(), v.String(), tt.want.Type(), tt.want.String())
		}
	}
	if len(got) != len(tests) {
		t.Errorf("got %d attributes, want %d: %v", len(got), len(tests), got)
	}

	if !strings.Contains(buf.String(), `"trace_id":"0102030405060708090a0b0c0d0e0f10"`) {
		t.Errorf("JSON line trace_id: %s", buf.String())
	}

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}

	jsonTime, err := time.Parse(time.RFC3339Nano, line["time"].(string))
	if err != nil || !jsonTime.Equal(timestamp) {
		t.Errorf("JSON time = %v (%v), want %s", line["time"], err, timestamp)
	}
}
