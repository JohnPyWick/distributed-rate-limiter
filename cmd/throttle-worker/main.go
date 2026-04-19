package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/store"
	"github.com/wick/showcase-rate-limiter/internal/telemetry"
	"github.com/wick/showcase-rate-limiter/internal/throttle"
)

func main() {
	cfg := config.Load("throttle-worker")
	logger := log.New(os.Stdout, "[throttle-worker] ", log.LstdFlags|log.LUTC)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	shutdownTelemetry, err := telemetry.Init(ctx, cfg.ServiceName, cfg.TraceStdout)
	if err != nil {
		logger.Fatalf("telemetry init: %v", err)
	}
	defer shutdownTelemetry(context.Background())

	st, err := store.New(ctx, cfg.PostgresURL)
	if err != nil {
		logger.Fatalf("postgres: %v", err)
	}
	defer st.Close()

	registry := metrics.New()
	_ = metrics.StartServer(ctx, cfg.HTTPAddr, cfg.ServiceName)
	consumer := kafka.NewConsumer(cfg.KafkaBrokers, "throttle-worker", cfg.TopicThrottled)
	defer consumer.Close()
	producer := kafka.NewProducer(cfg.KafkaBrokers, registry)
	defer producer.Close()

	worker := throttle.New(consumer, producer, st, registry, logger, cfg.TopicThrottled, cfg.TopicDLQ, "throttle-worker")
	if err := worker.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatalf("worker exited: %v", err)
	}
}
