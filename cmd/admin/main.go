package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wick/showcase-rate-limiter/internal/admin"
	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/store"
	"github.com/wick/showcase-rate-limiter/internal/telemetry"
)

func main() {
	cfg := config.Load("admin")
	logger := log.New(os.Stdout, "[admin] ", log.LstdFlags|log.LUTC)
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

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           admin.New(cfg, st).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Printf("admin listening on %s", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	_ = httpServer.Shutdown(shutdownCtx)
}
