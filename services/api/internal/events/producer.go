package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
	topic  string
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},    // гарантирует одинаковый ключ → одна партиция
			RequiredAcks: kafka.RequireAll, // ждём подтверждения от всех реплик
			Async:        false,            // синхронная отправка для гарантий (можно включить async для скорости)
		},
		topic: topic,
	}
}

func (p *Producer) Publish(ctx context.Context, eventType string, key string, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	event := Event{
		EventID:    uuid.New().String(),
		EventType:  eventType,
		OccurredAt: time.Now(),
		Producer:   "api",
		Payload:    payloadBytes,
		TraceID:    getTraceID(ctx), // из middleware
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := kafka.Message{
		Key:     []byte(key), // например, user_id или post_id
		Value:   eventBytes,
		Headers: []kafka.Header{},
	}

	// Инъекция trace контекста в заголовки
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for k, v := range carrier {
		msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: []byte(v)})
	}

	// Пытаемся отправить с таймаутом и ретраями
	const maxRetries = 3
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err = p.writer.WriteMessages(ctx, msg)
		if err == nil {
			return nil
		}
		// Если контекст отменён или другая фатальная ошибка – выходим
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		// Иначе ждём и повторяем
		time.Sleep(100 * time.Millisecond * time.Duration(attempt))
	}
	return fmt.Errorf("failed to publish after %d retries: %w", maxRetries, err)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

// getTraceID из контекста (если передаётся через middleware)
func getTraceID(ctx context.Context) string {
	if id, ok := ctx.Value("trace_id").(string); ok {
		return id
	}
	return ""
}
