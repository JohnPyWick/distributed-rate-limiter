package main

import (
	"context"
	"flag"
	"log"
	"os"
	"strings"
	"time"

	"github.com/wick/showcase-rate-limiter/internal/bench"
	"github.com/wick/showcase-rate-limiter/internal/model"
)

func main() {
	var adminURL string
	var gatewayURL string
	var tenantID string
	var routePrefix string
	var algorithmsRaw string
	var duration time.Duration
	var concurrency int
	var limit int64
	var windowSeconds int64
	var burst int64
	var reportDir string
	var subjectID string

	flag.StringVar(&adminURL, "admin-url", "http://localhost:8081", "Admin API base URL")
	flag.StringVar(&gatewayURL, "gateway-url", "http://localhost:8080", "Gateway base URL")
	flag.StringVar(&tenantID, "tenant", "demo", "Tenant ID used in benchmark requests")
	flag.StringVar(&routePrefix, "route-prefix", "/bench", "Benchmark route prefix")
	flag.StringVar(&algorithmsRaw, "algorithms", "fixed-window,sliding-window-log,sliding-window-counter,token-bucket,gcra", "Comma-separated algorithms")
	flag.DurationVar(&duration, "duration", 10*time.Second, "Benchmark duration per algorithm")
	flag.IntVar(&concurrency, "concurrency", 32, "Concurrent workers")
	flag.Int64Var(&limit, "limit", 100, "Rate limit per window")
	flag.Int64Var(&windowSeconds, "window-seconds", 60, "Rate-limit window in seconds")
	flag.Int64Var(&burst, "burst", 100, "Burst capacity")
	flag.StringVar(&reportDir, "report-dir", "reports", "Directory for benchmark outputs")
	flag.StringVar(&subjectID, "subject-id", "bench-subject", "Subject identifier used for benchmark requests")
	flag.Parse()

	algorithms := make([]model.Algorithm, 0)
	for _, part := range strings.Split(algorithmsRaw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			algorithms = append(algorithms, model.Algorithm(trimmed))
		}
	}

	runner := bench.New()
	results, err := runner.Run(context.Background(), bench.Options{
		AdminURL:      adminURL,
		GatewayURL:    gatewayURL,
		TenantID:      tenantID,
		RoutePrefix:   routePrefix,
		Algorithms:    algorithms,
		Concurrency:   concurrency,
		Duration:      duration,
		Limit:         limit,
		WindowSeconds: windowSeconds,
		Burst:         burst,
		ReportDir:     reportDir,
		RouteClass:    model.RouteClassStrict,
		FailureMode:   model.FailureModeFailClosed,
		AsyncTopic:    "rate-limit.throttled",
		SubjectID:     subjectID,
	})
	if err != nil {
		log.Fatalf("benchmark failed: %v", err)
	}

	for _, result := range results {
		log.Printf("%s requests=%d allowed=%d throttled=%d p95=%.2fms", result.Algorithm, result.Requests, result.Allowed, result.Throttled, result.P95Millis)
	}

	if len(results) == 0 {
		os.Exit(1)
	}
}
