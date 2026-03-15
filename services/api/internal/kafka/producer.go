package kafka

import (
	"context"
	"encoding/json"
	"time"

	"github.com/docker/docker/daemon/logger"
	"github.com/google/uuid"
)

// services/api/internal/kafka/producer.go
type Producer struct {
	writer *kafka.Writer
	topic  string
	logger logger.Logger
}

func NewProducer(brokers []string, topic string, l logger.Logger) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    topic,
			Balancer: &kafka.Hash{}, // чтобы сообщения с одинаковым ключом шли в одну партицию
		},
		topic:  topic,
		logger: l,
	}
}

func (p *Producer) Publish(ctx context.Context, eventType string, key string, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	event := events.Event{
		EventID:    uuid.New().String(),
		EventType:  eventType,
		OccurredAt: time.Now(),
		Producer:   "api",
		Payload:    payloadBytes,
		TraceID:    getTraceID(ctx), // из контекста
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(key), // например, user_id или post_id для сохранения порядка
		Value: eventBytes,
	}

	return p.writer.WriteMessages(ctx, msg)
}

// Graceful shutdown
func (p *Producer) Close() error {
	return p.writer.Close()
}
