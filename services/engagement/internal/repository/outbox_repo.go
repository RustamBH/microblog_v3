// internal/repository/outbox_repo.go
package repository

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type OutboxRecord struct {
	ID        string
	EventType string
	Key       string
	Payload   json.RawMessage
	CreatedAt time.Time
}

func (r *Repository) SaveOutbox(ctx context.Context, tx pgx.Tx, eventType, key string, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	query := `INSERT INTO outbox (id, event_type, key, payload, created_at) 
              VALUES ($1, $2, $3, $4, $5)`
	_, err = tx.Exec(ctx, query, uuid.New().String(), eventType, key, payloadBytes, time.Now())
	return err
}

func (r *Repository) FetchUnpublishedOutbox(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.db.Query(ctx, `
        SELECT id, event_type, key, payload, created_at
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY created_at
        LIMIT $1
    `, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var rec OutboxRecord
		if err := rows.Scan(&rec.ID, &rec.EventType, &rec.Key, &rec.Payload, &rec.CreatedAt); err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, nil
}

func (r *Repository) MarkOutboxPublished(ctx context.Context, id string) error {
	_, err := r.db.Exec(ctx, `UPDATE outbox SET published_at = NOW() WHERE id = $1`, id)
	return err
}
