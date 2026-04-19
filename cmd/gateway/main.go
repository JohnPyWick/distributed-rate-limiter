package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/gateway"
	"github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/limiter"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/redisstore"
	"github.com/wick/showcase-rate-limiter/internal/telemetry"
)

func main() {
	cfg := config.Load("gateway")
	logger := log.New(os.Stdout, "[gateway] ", log.LstdFlags|log.LUTC)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	shutdownTelemetry, err := telemetry.Init(ctx, cfg.ServiceName, cfg.TraceStdout)
	if err != nil {
		logger.Fatalf("telemetry init: %v", err)
	}
	defer shutdownTelemetry(context.Background())

	redisClient := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:    []string{cfg.RedisAddr},
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer redisClient.Close()

	registry := metrics.New()
	redisStore := redisstore.New(redisClient, cfg.RedisPrefix)
	producer := kafka.NewProducer(cfg.KafkaBrokers, registry)
	defer producer.Close()

	limiterClient := limiter.New(redisClient, cfg.RedisPrefix, cfg.RedisHMACSecret, registry)
	server, err := gateway.New(cfg, redisStore, limiterClient, producer, registry, logger)
	if err != nil {
		logger.Fatalf("gateway init: %v", err)
	}

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Printf("gateway listening on %s", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	_ = gateway.Shutdown(shutdownCtx, httpServer)
}
