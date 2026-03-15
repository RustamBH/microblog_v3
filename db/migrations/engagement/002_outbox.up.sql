-- db/migrations/api/002_outbox.up.sql
CREATE TABLE outbox (
                        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                        event_type VARCHAR(100) NOT NULL,
                        key VARCHAR(255) NOT NULL,          -- ключ партиции (например, user_id, post_id)
                        payload JSONB NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        published_at TIMESTAMPTZ            -- NULL, если ещё не опубликовано
);

CREATE INDEX idx_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;