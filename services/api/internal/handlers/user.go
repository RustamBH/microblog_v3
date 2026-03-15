package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

func (h *Handlers) RegisterUser(w http.ResponseWriter, r *http.Request) {
	ctx, span := otel.Tracer("service").Start(ctx, "RegisterUser")
	defer span.End()
	span.SetAttributes(attribute.String("username", username))

	var req RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondWithError(w, http.StatusBadRequest, "invalid json")
		return
	}

	ctx := r.Context()
	user, err := h.service.RegisterUser(ctx, req.Username)
	if err != nil {
		respondWithError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Публикуем событие (асинхронно, но в фоне можно повторить)
	go func() {
		// Используем новый контекст с таймаутом, чтобы не блокировать ответ
		pubCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		payload := events.UserRegisteredPayload{
			UserID:   user.ID,
			Username: user.Username,
		}
		if err := h.producer.Publish(pubCtx, events.EventUserRegistered, user.ID, payload); err != nil {
			h.logger.Error("failed to publish UserRegistered", "error", err, "user_id", user.ID)
			// Здесь можно записать в локальный журнал для последующего повторения
		}
	}()

	respondWithJSON(w, http.StatusCreated, user)
}
