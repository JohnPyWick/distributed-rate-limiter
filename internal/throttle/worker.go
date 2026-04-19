package throttle

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	kafkautil "github.com/wick/showcase-rate-limiter/internal/kafka"
	"github.com/wick/showcase-rate-limiter/internal/metrics"
	"github.com/wick/showcase-rate-limiter/internal/model"
	"github.com/wick/showcase-rate-limiter/internal/store"
)

type Worker struct {
	consumer *kafkautil.Consumer
	producer *kafkautil.Producer
	store    *store.Store
	metrics  *metrics.Registry
	logger   *log.Logger
	topic    string
	dlqTopic string
	groupID  string
}

func New(consumer *kafkautil.Consumer, producer *kafkautil.Producer, st *store.Store, registry *metrics.Registry, logger *log.Logger, topic, dlqTopic, groupID string) *Worker {
	return &Worker{
		consumer: consumer,
		producer: producer,
		store:    st,
		metrics:  registry,
		logger:   logger,
		topic:    topic,
		dlqTopic: dlqTopic,
		groupID:  groupID,
	}
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var event model.ThrottleEvent
		msg, err := w.consumer.FetchJSON(ctx, &event)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.logger.Printf("throttle fetch error: %v", err)
			continue
		}

		start := time.Now()
		if w.metrics != nil {
			w.metrics.QueueLag.WithLabelValues(w.topic, w.groupID).Set(time.Since(msg.Time).Seconds())
		}
		if err := w.store.SaveThrottleEvent(ctx, event); err != nil {
			w.logger.Printf("failed to persist throttle event: %v", err)
			w.publishDLQ(ctx, msg, err)
			continue
		}
		if err := w.consumer.Commit(ctx, msg); err != nil {
			w.logger.Printf("failed to commit message: %v", err)
			continue
		}
		if w.metrics != nil {
			w.metrics.WorkerRuns.WithLabelValues("throttle-worker", "success").Inc()
			w.metrics.WorkerSeconds.WithLabelValues("throttle-worker").Observe(time.Since(start).Seconds())
		}
	}
}

func (w *Worker) publishDLQ(ctx context.Context, msg kafka.Message, reason error) {
	if w.producer == nil {
		return
	}
	payload := map[string]any{
		"reason": reason.Error(),
		"value":  string(msg.Value),
		"topic":  msg.Topic,
		"time":   msg.Time.UTC(),
	}
	if err := w.producer.PublishJSON(ctx, w.dlqTopic, string(msg.Key), payload); err != nil {
		w.logger.Printf("failed to publish DLQ message: %v", err)
	}
}

func DecodeEvent(raw []byte) (model.ThrottleEvent, error) {
	var event model.ThrottleEvent
	err := json.Unmarshal(raw, &event)
	return event, err
}
