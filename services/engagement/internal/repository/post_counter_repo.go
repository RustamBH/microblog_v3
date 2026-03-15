package repository

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// internal/repository/post_counter_repo.go
func (r *Repository) IncrementLikeCount(ctx context.Context, postID string) error {
	query := `
        INSERT INTO post_like_counters (post_id, like_count, updated_at)
        VALUES ($1, 1, NOW())
        ON CONFLICT (post_id) DO UPDATE
        SET like_count = post_like_counters.like_count + 1,
            updated_at = NOW()
    `
	_, err := r.db.Exec(ctx, query, postID)
	return err
}

func (r *Repository) GetLikeCount(ctx context.Context, postID string) (int, error) {
	var count int
	err := r.db.QueryRow(ctx, `SELECT like_count FROM post_like_counters WHERE post_id = $1`, postID).Scan(&count)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil // нет записей – значит 0 лайков
	}
	return count, err
}
