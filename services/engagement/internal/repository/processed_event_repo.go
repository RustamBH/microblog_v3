package repository

import "context"

// internal/repository/processed_event_repo.go
func (r *Repository) MarkProcessed(ctx context.Context, eventID string) error {
	_, err := r.db.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1)`, eventID)
	return err
}

func (r *Repository) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)`, eventID).Scan(&exists)
	return exists, err
}
