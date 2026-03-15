package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/docker/docker/daemon/logger"
)

type Consumer struct {
	reader   *kafka.Reader
	repo     *repository.Repository
	logger   logger.Logger
	shutdown chan struct{}
	wg       sync.WaitGroup
}

func NewConsumer(brokers []string, topic, groupID string, repo *repository.Repository, log logger.Logger) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	return &Consumer{
		reader:   r,
		repo:     repo,
		logger:   log,
		shutdown: make(chan struct{}),
	}
}

func (c *Consumer) Start() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-c.shutdown:
				return
			default:
				msg, err := c.reader.FetchMessage(context.Background())
				if err != nil {
					c.logger.Error("fetch message", "error", err)
					continue
				}
				if err := c.processMessage(msg); err != nil {
					c.logger.Error("process message", "error", err, "offset", msg.Offset)
					// не коммитим – сообщение будет перечитано
					continue
				}
				if err := c.reader.CommitMessages(context.Background(), msg); err != nil {
					c.logger.Error("commit message", "error", err)
				}
			}
		}
	}()
}

func (c *Consumer) processMessage(msg kafka.Message) error {
	// Извлечение контекста из заголовков
	carrier := propagation.MapCarrier{}
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)
	ctx, span := otel.Tracer("consumer").Start(ctx, "processMessage")
	defer span.End()

	var event events.Event
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal event: %w", err)
	}

	// Идемпотентность
	processed, err := c.repo.IsProcessed(context.Background(), event.EventID)
	if err != nil {
		return err
	}
	if processed {
		// уже обработано, можно коммитить
		return nil
	}

	// Обработка по типу события
	switch event.EventType {
	case events.EventPostLiked:
		var payload events.PostLikedPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return err
		}
		if err := c.repo.IncrementLikeCount(context.Background(), payload.PostID); err != nil {
			return err
		}
	// другие типы можно игнорировать или логировать
	case events.EventUserRegistered:
		// можно ничего не делать, но можем записать для будущих нужд
	case events.EventPostCreated:
		// тоже пока не агрегируем
	default:
		c.logger.Warn("unknown event type", "type", event.EventType)
	}

	// Помечаем обработанным
	if err := c.repo.MarkProcessed(context.Background(), event.EventID); err != nil {
		return err
	}

	return nil
}

func (c *Consumer) Stop() {
	close(c.shutdown)
	c.wg.Wait()
	c.reader.Close()
}
