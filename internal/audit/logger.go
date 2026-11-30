package audit

import (
	"context"
	"log"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"
)

const capacity = 256

type Logger struct {
	ch      chan Record
	log     *slog.Logger
	otelLog otellog.Logger
}

// New takes the provider the OTel records go to. When OTLP is off, the caller
// passes a noop provider, so emit never has to ask whether export is on.
func New(lp otellog.LoggerProvider) *Logger {
	return &Logger{
		ch:      make(chan Record, capacity),
		log:     slog.New(slog.NewJSONHandler(os.Stdout, nil)),
		otelLog: lp.Logger("pgshard/audit"),
	}
}

// Write blocks when the channel is full. That is the audit choice:
// a slow writer stalls queries, and a line is not dropped.
// OTel export behind it only queues, so it cannot fill the channel.
// Write runs on the query path, so this is the time of the decision,
// not of the later write to stdout.
func (l *Logger) Write(r Record) {
	if r.Timestamp.IsZero() {
		r.Timestamp = time.Now()
	}
	l.ch <- r
}

func (l *Logger) Run() {
	for r := range l.ch {
		l.emit(r)
	}
}

// Close unblocks Run after the records already queued have been written.
func (l *Logger) Close() {
	close(l.ch)
}

// slog's Info stamps time.Now(), which here is when Run got to the record.
// Building the slog.Record by hand puts the decision time in the "time" key.
func (l *Logger) emit(r Record) {
	rec := slog.NewRecord(r.Timestamp, slog.LevelInfo, "audit", 0)
	rec.Add(
		"conn", r.Conn,
		"agent", r.Agent,
		"op", r.Op,
		"tables", orEmpty(r.Tables),
		"shards", orEmpty(r.Shards),
		"route", r.Route,
		"decision", r.Decision,
		"reason", r.Reason,
		"sqlstate", r.SQLState,
		"duration_ms", r.Duration.Milliseconds(),
		"rows", r.Rows,
		"sql", r.SQL,
		"fingerprint", r.Fingerprint,
		"trace_id", r.SpanContext.TraceID().String(),
	)
	if err := l.log.Handler().Handle(context.Background(), rec); err != nil {
		// stdout is the durable record, so a lost line must not be silent.
		// The OTel copy below may still reach the backend.
		log.Printf("audit: stdout write failed: %v (conn=%d decision=%s trace_id=%s)", err, r.Conn, r.Decision, r.SpanContext.TraceID())
	}

	l.exportOtel(r)
}

// exportOtel sends r as an OTel log record. With the batch processor behind
// otelLog this only queues the record, so a slow backend never holds up Run.
func (l *Logger) exportOtel(r Record) {
	var rec otellog.Record
	rec.SetTimestamp(r.Timestamp)
	rec.SetObservedTimestamp(time.Now())
	rec.SetSeverity(otellog.SeverityInfo)
	rec.SetSeverityText("INFO")
	rec.SetBody(attribute.StringValue("audit"))
	rec.AddAttributes(
		attribute.Int64("conn", int64(r.Conn)),
		attribute.String("agent", r.Agent),
		attribute.String("op", r.Op),
		attribute.StringSlice("tables", orEmpty(r.Tables)),
		attribute.StringSlice("shards", orEmpty(r.Shards)),
		attribute.String("route", r.Route),
		attribute.String("decision", r.Decision),
		attribute.String("reason", r.Reason),
		attribute.String("sqlstate", r.SQLState),
		attribute.Int64("duration_ms", r.Duration.Milliseconds()),
		attribute.Int("rows", r.Rows),
		attribute.String("sql", r.SQL),
		attribute.String("fingerprint", r.Fingerprint),
	)

	// The SDK reads the trace and span ID from ctx, which is what links this
	// record to the query's trace in a backend.
	ctx := trace.ContextWithSpanContext(context.Background(), r.SpanContext)
	l.otelLog.Emit(ctx, rec)
}
