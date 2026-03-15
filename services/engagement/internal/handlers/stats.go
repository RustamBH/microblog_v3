package handlers

import (
	"net/http"

	"github.com/gorilla/mux"
)

// services/engagement/internal/handlers/stats.go
func (h *Handlers) GetPostStats(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	postID := vars["id"]

	count, err := h.repo.GetLikeCount(r.Context(), postID)
	if err != nil {
		respondWithError(w, http.StatusInternalServerError, err.Error())
		return
	}

	respondWithJSON(w, http.StatusOK, map[string]interface{}{
		"post_id":    postID,
		"like_count": count,
	})
}
