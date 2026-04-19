package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/wick/showcase-rate-limiter/internal/metrics"
)

type Producer struct {
	writer  *kafkago.Writer
	metrics *metrics.Registry
}

func NewProducer(brokers []string, registry *metrics.Registry) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(brokers...),
			RequiredAcks: kafkago.RequireOne,
			Async:        false,
			Balancer:     &kafkago.LeastBytes{},
			BatchTimeout: 50 * time.Millisecond,
		},
		metrics: registry,
	}
}

func (p *Producer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

func (p *Producer) PublishJSON(ctx context.Context, topic, key string, payload any) error {
	if p == nil || p.writer == nil {
		return nil
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	err = p.writer.WriteMessages(ctx, kafkago.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: body,
		Time:  time.Now().UTC(),
	})
	status := "success"
	if err != nil {
		status = "error"
	}
	if p.metrics != nil {
		p.metrics.KafkaPublishes.WithLabelValues(topic, status).Inc()
	}
	return err
}

type Consumer struct {
	reader *kafkago.Reader
}

func NewConsumer(brokers []string, groupID, topic string) *Consumer {
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:     brokers,
			GroupID:     groupID,
			Topic:       topic,
			StartOffset: kafkago.FirstOffset,
			MaxWait:     500 * time.Millisecond,
		}),
	}
}

func (c *Consumer) Close() error {
	if c == nil || c.reader == nil {
		return nil
	}
	return c.reader.Close()
}

func (c *Consumer) FetchJSON(ctx context.Context, target any) (kafkago.Message, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return kafkago.Message{}, err
	}
	if err := json.Unmarshal(msg.Value, target); err != nil {
		return msg, err
	}
	return msg, nil
}

func (c *Consumer) Commit(ctx context.Context, msg kafkago.Message) error {
	return c.reader.CommitMessages(ctx, msg)
}

func BrokerList(brokers []string) string {
	return strings.Join(brokers, ",")
}

func TopicLagKey(topic, group string) string {
	return fmt.Sprintf("%s|%s", topic, group)
}
