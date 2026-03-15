// internal/outbox/relay.go
package outbox

import (
	"context"
	"encoding/json"
	"time"

	"microblog/api/internal/events"
	"microblog/api/internal/repository"
)

type Relay struct {
	repo      *repository.Repository
	producer  *events.Producer
	interval  time.Duration
	batchSize int
	stopChan  chan struct{}
}

func NewRelay(repo *repository.Repository, producer *events.Producer, interval time.Duration, batchSize int) *Relay {
	return &Relay{
		repo:      repo,
		producer:  producer,
		interval:  interval,
		batchSize: batchSize,
		stopChan:  make(chan struct{}),
	}
}

func (r *Relay) Start() {
	go func() {
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()
		for {
			select {
			case <-r.stopChan:
				return
			case <-ticker.C:
				r.processBatch()
			}
		}
	}()
}

func (r *Relay) Stop() {
	close(r.stopChan)
}

func (r *Relay) processBatch() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	records, err := r.repo.FetchUnpublishedOutbox(ctx, r.batchSize)
	if err != nil {
		// log error
		return
	}

	for _, rec := range records {
		// Пытаемся опубликовать
		if err := r.producer.PublishRaw(ctx, rec.EventType, rec.Key, rec.Payload); err != nil {
			// log, но не удаляем – повторим в следующем цикле
			continue
		}
		// Помечаем опубликованным
		if err := r.repo.MarkOutboxPublished(ctx, rec.ID); err != nil {
			// log – в идеале повтор, но риск двойной отправки невелик
		}
	}
}

func (r *Relay) updateQueueSize() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	count, err := r.repo.CountUnpublishedOutbox(ctx) // нужно добавить метод
	if err == nil {
		metrics.OutboxQueueSize.Set(float64(count))
	}
}
