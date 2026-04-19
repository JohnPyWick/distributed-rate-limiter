package rulesync

import (
	"context"
	"log"
	"time"

	"github.com/wick/showcase-rate-limiter/internal/config"
	"github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/model"
	"github.com/wick/showcase-rate-limiter/internal/redisstore"
	"github.com/wick/showcase-rate-limiter/internal/store"
)

type Worker struct {
	cfg        config.Config
	store      *store.Store
	redisStore *redisstore.Store
	producer   *kafka.Producer
	metrics    *metrics.Registry
	logger     *log.Logger
}

func New(cfg config.Config, st *store.Store, redisStore *redisstore.Store, producer *kafka.Producer, registry *metrics.Registry, logger *log.Logger) *Worker {
	return &Worker{
		cfg:        cfg,
		store:      st,
		redisStore: redisStore,
		producer:   producer,
		metrics:    registry,
		logger:     logger,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	pollTicker := time.NewTicker(w.cfg.RulePollInterval)
	defer pollTicker.Stop()
	reconcileTicker := time.NewTicker(w.cfg.ReconcileInterval)
	defer reconcileTicker.Stop()

	if err := w.reconcile(ctx); err != nil {
		w.logger.Printf("initial reconcile failed: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pollTicker.C:
			if err := w.processOutbox(ctx); err != nil {
				w.logger.Printf("outbox sync failed: %v", err)
			}
		case <-reconcileTicker.C:
			if err := w.reconcile(ctx); err != nil {
				w.logger.Printf("full reconcile failed: %v", err)
			}
		}
	}
}

func (w *Worker) processOutbox(ctx context.Context) error {
	start := time.Now()
	events, err := w.store.FetchPendingOutbox(ctx, 128)
	if err != nil {
		w.observe("rule-sync", "error", start)
		return err
	}
	if len(events) == 0 {
		w.observe("rule-sync", "idle", start)
		return nil
	}

	processed := make([]int64, 0, len(events))
	for _, event := range events {
		snapshot, err := w.store.LoadRuleSnapshot(ctx, event.RuleID)
		if err != nil {
			w.logger.Printf("failed to load rule snapshot: outbox_id=%d err=%v", event.ID, err)
			continue
		}
		snapshot.SyncedAt = time.Now().UTC()
		if err := w.redisStore.SetRuleSnapshot(ctx, snapshot); err != nil {
			w.logger.Printf("failed to sync snapshot to redis: rule_id=%d err=%v", event.RuleID, err)
			continue
		}
		if err := w.redisStore.PublishInvalidation(ctx, snapshot.TenantID, snapshot.RouteKey, snapshot.Version); err != nil {
			w.logger.Printf("failed to publish invalidation: %v", err)
		}
		if w.producer != nil {
			if err := w.producer.PublishJSON(ctx, w.cfg.TopicRuleSync, snapshot.RouteKey, snapshot); err != nil {
				w.logger.Printf("failed to publish rule-sync event: %v", err)
			}
		}
		version, err := w.redisStore.GetActiveVersion(ctx, snapshot.TenantID, snapshot.RouteKey)
		if err == nil && w.metrics != nil {
			w.metrics.VersionDrift.WithLabelValues(snapshot.TenantID, snapshot.RouteKey).Set(float64(snapshot.Version - version))
		}
		processed = append(processed, event.ID)
	}

	if err := w.store.MarkOutboxProcessed(ctx, processed); err != nil {
		w.observe("rule-sync", "error", start)
		return err
	}
	w.observe("rule-sync", "success", start)
	return nil
}

func (w *Worker) reconcile(ctx context.Context) error {
	start := time.Now()
	rules, err := w.store.LoadAllRuleSnapshots(ctx)
	if err != nil {
		w.observe("reconcile", "error", start)
		return err
	}
	for _, rule := range rules {
		rule.SyncedAt = time.Now().UTC()
		if err := w.redisStore.SetRuleSnapshot(ctx, rule); err != nil {
			w.observe("reconcile", "error", start)
			return err
		}
	}
	w.observe("reconcile", "success", start)
	return nil
}

func (w *Worker) observe(worker, status string, start time.Time) {
	if w.metrics == nil {
		return
	}
	w.metrics.WorkerRuns.WithLabelValues(worker, status).Inc()
	w.metrics.WorkerSeconds.WithLabelValues(worker).Observe(time.Since(start).Seconds())
}

func SnapshotPayload(snapshot model.RuleSnapshot) model.RuleSnapshot {
	snapshot.SyncedAt = time.Now().UTC()
	return snapshot
}
