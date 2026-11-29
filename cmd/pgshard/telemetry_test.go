package main

import (
	"context"
	"errors"
	"testing"

	sdklog "go.opentelemetry.io/otel/sdk/log"
)

func TestOTLPEnabled(t *testing.T) {
	tests := []struct {
		name   string
		env    map[string]string
		signal string
		want   bool
	}{
		{"nothing set", nil, "TRACES", false},
		{"base set", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318"}, "TRACES", true},
		{"base set, logs", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318"}, "LOGS", true},
		{"own signal set", map[string]string{"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://localhost:4318/v1/logs"}, "LOGS", true},
		{"only the other signal set", map[string]string{"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://localhost:4318/v1/logs"}, "TRACES", false},
		{"empty string is unset", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": ""}, "TRACES", false},
	}

	for _, tt := range tests {
		getenv := func(k string) string {
			return tt.env[k]
		}

		if got := otlpEnabled(tt.signal, getenv); got != tt.want {
			t.Errorf("%s: otlpEnabled(%q) = %v, want %v", tt.name, tt.signal, got, tt.want)
		}
	}
}

type failingExporter struct {
	sdklog.Exporter
}

func (failingExporter) Export(context.Context, []sdklog.Record) error {
	return errors.New("connection refused")
}

func TestLogsExporterNamesSignal(t *testing.T) {
	err := logsExporter{failingExporter{}}.Export(context.Background(), nil)
	if err == nil || err.Error() != "logs export: connection refused" {
		t.Fatalf("err = %v", err)
	}
}
