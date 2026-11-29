package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// logsExporter prefixes export errors with the signal, the way the trace
// exporter already does ("traces export: ..."). The log exporter has no such
// wrapper, so a failed export printed as a bare "Post ...".
type logsExporter struct {
	sdklog.Exporter
}

// otlpEnabled reports whether a signal ("TRACES" or "LOGS") goes out over OTLP.
// The HTTP exporters fall back to localhost:4318 when no endpoint is set,
// so the decision has to be made here, before an exporter is built.
func otlpEnabled(signal string, getenv func(string) string) bool {
	return getenv("OTEL_EXPORTER_OTLP_"+signal+"_ENDPOINT") != "" ||
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
}

// newResource names the service on every span and, later, every log record.
// WithFromEnv comes last so OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES
// override the default: when detectors are merged, the later one wins.
func newResource(ctx context.Context) (*resource.Resource, error) {
	return resource.New(
		ctx,
		resource.WithTelemetrySDK(),
		resource.WithAttributes(semconv.ServiceName("pgshard")),
		resource.WithFromEnv(),
	)
}

// newTracerProvider exports over OTLP HTTP when an endpoint is set, and to stdout otherwise.
func newTracerProvider(ctx context.Context, res *resource.Resource) (*sdktrace.TracerProvider, error) {
	if !otlpEnabled("TRACES", os.Getenv) {
		exp, err := stdouttrace.New(stdouttrace.WithPrettyPrint())
		if err != nil {
			return nil, fmt.Errorf("stdout trace exporter: %w", err)
		}

		// Sync is fine for a local write, and each span prints before the
		// query returns, which is what you want when reading a dev run.
		return sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithResource(res)), nil
	}

	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp trace exporter: %w", err)
	}

	// Batch so a slow backend never sits on the query path.
	// A full queue drops spans rather than blocking.
	return sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res)), nil
}

// newLoggerProvider returns nil when no endpoint is set.
// The audit logger then writes only its stdout JSON line.
func newLoggerProvider(ctx context.Context, res *resource.Resource) (*sdklog.LoggerProvider, error) {
	if !otlpEnabled("LOGS", os.Getenv) {
		return nil, nil
	}

	exp, err := otlploghttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp log exporter: %w", err)
	}

	return sdklog.NewLoggerProvider(
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logsExporter{exp})),
		sdklog.WithResource(res),
	), nil
}

func (e logsExporter) Export(ctx context.Context, records []sdklog.Record) error {
	if err := e.Exporter.Export(ctx, records); err != nil {
		return fmt.Errorf("logs export: %w", err)
	}

	return nil
}

// shutdownWithin gives one provider its own time to flush, so a flush stuck
// on a failing backend for one signal cannot use up the other's time. The
// signal ctx is already cancelled by now, so each one starts from Background.
func shutdownWithin(name string, d time.Duration, shutdown func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()

	if err := shutdown(ctx); err != nil {
		log.Printf("%s shutdown: %v", name, err)
	}
}
