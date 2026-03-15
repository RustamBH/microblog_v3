package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/docker/docker/daemon/logger"
)

// services/engagement/internal/consumer/consumer.go
type Consumer struct {
	reader   *kafka.Reader
	repo     *repository.AggregateRepository
	logger   logger.Logger
	shutdown chan struct{}
	wg       sync.WaitGroup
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
					c.logger.Error("process message", "error", err)
					// не коммитим – сообщение будет перечитано
					continue
				}

				// коммитим после успешной обработки
				if err := c.reader.CommitMessages(context.Background(), msg); err != nil {
					c.logger.Error("commit message", "error", err)
				}
			}
		}
	}()
}

func (c *Consumer) processMessage(msg kafka.Message) error {
	var event events.Event
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal event: %w", err)
	}

	// Проверяем, не обрабатывали ли уже этот event_id
	processed, err := c.repo.IsEventProcessed(context.Background(), event.EventID)
	if err != nil {
		return err
	}
	if processed {
		// уже обработано – можно коммитить
		return nil
	}

	// Обрабатываем в зависимости от типа
	switch event.EventType {
	case events.EventPostLiked:
		var payload events.PostLikedPayload
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return err
		}
		if err := c.repo.IncrementPostLike(context.Background(), payload.PostID); err != nil {
			return err
		}
		// ... другие типы
	}

	// Помечаем как обработанное
	if err := c.repo.MarkEventProcessed(context.Background(), event.EventID); err != nil {
		return err
	}

	return nil
}

func (c *Consumer) Stop() {
	close(c.shutdown)
	c.wg.Wait()
	c.reader.Close()
}
