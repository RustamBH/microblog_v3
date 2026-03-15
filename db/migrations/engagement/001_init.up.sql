CREATE TABLE processed_events (
                                  event_id UUID PRIMARY KEY,
                                  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE post_like_counters (
                                    post_id UUID PRIMARY KEY,
                                    like_count INT NOT NULL DEFAULT 0,
                                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);