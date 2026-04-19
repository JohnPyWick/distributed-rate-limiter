package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/redisstore"
	"github.com/wick/showcase-rate-limiter/internal/rulesync"
	"github.com/wick/showcase-rate-limiter/internal/store"
	"github.com/wick/showcase-rate-limiter/internal/telemetry"
)

func main() {
	cfg := config.Load("rule-sync-worker")
	logger := log.New(os.Stdout, "[rule-sync] ", log.LstdFlags|log.LUTC)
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

	redisClient := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:    []string{cfg.RedisAddr},
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer redisClient.Close()

	registry := metrics.New()
	_ = metrics.StartServer(ctx, cfg.HTTPAddr, cfg.ServiceName)
	producer := kafka.NewProducer(cfg.KafkaBrokers, registry)
	defer producer.Close()
	worker := rulesync.New(cfg, st, redisstore.New(redisClient, cfg.RedisPrefix), producer, registry, logger)

	if err := worker.Run(ctx); err != nil && err != context.Canceled {
		logger.Fatalf("worker exited: %v", err)
	}
}
