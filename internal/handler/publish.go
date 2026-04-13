package handler

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/squall-chua/go-sse-server/internal/broker"
)

// PublishRequest represents the payload for the publish API.
type PublishRequest struct {
	Event string `json:"event"`
	Data  string `json:"data"`
}

// PublishHandler creates handlers for different publish modes.
func PublishHandler(b broker.Broadcaster, mode broker.TargetMode) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req PublishRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}

		target := broker.Target{Mode: mode}
		switch mode {
		case broker.Group:
			target.GroupID = chi.URLParam(r, "name")
		case broker.Direct:
			target.ClientID = chi.URLParam(r, "id")
		}

		msg := broker.Message{
			Target: target,
			Event:  req.Event,
			Data:   req.Data,
		}

		if err := b.Publish(r.Context(), msg); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	}
}
