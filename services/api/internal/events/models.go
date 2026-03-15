package events

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type Event struct {
	EventID    string          `json:"event_id"`
	EventType  string          `json:"event_type"`
	OccurredAt time.Time       `json:"occurred_at"`
	Producer   string          `json:"producer"`
	Payload    json.RawMessage `json:"payload"`
	TraceID    string          `json:"trace_id,omitempty"`
}

const (
	EventUserRegistered = "UserRegistered"
	EventPostCreated    = "PostCreated"
	EventPostLiked      = "PostLiked"
)

type UserRegisteredPayload struct {
	UserID   string `json:"user_id"`
	Username string `json:"username"`
}

type PostCreatedPayload struct {
	PostID   string `json:"post_id"`
	AuthorID string `json:"author_id"`
	Content  string `json:"content"`
}

type PostLikedPayload struct {
	PostID string `json:"post_id"`
	UserID string `json:"user_id"`
}
