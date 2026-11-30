package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/faranjit/pgshard/internal/audit"
	"github.com/faranjit/pgshard/internal/config"
	"github.com/faranjit/pgshard/internal/policy"
	"github.com/faranjit/pgshard/internal/proxy"
	"github.com/faranjit/pgshard/internal/router"
	"github.com/go-logr/stdr"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/noop"
)

func main() {
	path := flag.String("config", "pgshard.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*path)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	policy := policy.New(cfg.Agents)
	if policy.Enabled() {
		log.Printf("governance is ON, %d agents configured", len(cfg.Agents))
	} else {
		log.Printf("governance is OFF, all queries allowed")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// stop restores the default SIGINT, which exits. The first Ctrl+C
	// drains. A second one kills the process if the drain is stuck.
	go func() {
		<-ctx.Done()
		stop()
	}()

	res, err := newResource(ctx)
	if err != nil {
		log.Fatalf("telemetry: %v", err)
	}

	tp, err := newTracerProvider(ctx, res)
	if err != nil {
		log.Fatalf("telemetry: %v", err)
	}
	otel.SetTracerProvider(tp)

	lp, err := newLoggerProvider(ctx, res)
	if err != nil {
		log.Fatalf("telemetry: %v", err)
	}

	// lp is nil when OTLP logs are off. Passing a nil *sdklog.LoggerProvider
	// as the interface would give audit a non-nil interface that panics on
	// first use, so the choice is made here.
	var logs otellog.LoggerProvider = noop.NewLoggerProvider()
	if lp != nil {
		// Verbosity 1 turns on OTel's Warn lines. The one that matters is
		// "dropped log records" from the log batch processor when its queue is
		// full. The trace batcher only reports drops at V(8), so this is for logs.
		stdr.SetVerbosity(1)
		logs = lp
	}

	records := audit.New(logs)
	done := make(chan struct{})
	go func() {
		records.Run()
		close(done)
	}()

	router := router.New(cfg.ShardKey, len(cfg.Shards))
	proxy := proxy.New(cfg, router, policy, records)

	log.Printf("pgshard is listening on %s with %d shards and %d agents", cfg.ListenAddr, len(cfg.Shards), len(cfg.Agents))

	err = proxy.ListenAndServe(ctx)
	records.Close()
	<-done

	if lp != nil {
		shutdownWithin("log", 5*time.Second, lp.Shutdown)
	}
	shutdownWithin("trace", 5*time.Second, tp.Shutdown)

	if err != nil {
		log.Fatalf("Failed to start pgshard: %v", err)
	}
}
