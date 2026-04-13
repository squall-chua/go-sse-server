package handler

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/squall-chua/go-sse-server/internal/hub"
	"github.com/squall-chua/go-sse-server/internal/middleware"
)

// SSEHandler handles the GET /events endpoint for public SSE connections.
func SSEHandler(h *hub.Hub, bufferSize int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Ensure flusher support
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		claims := middleware.GetClaims(r.Context())
		if claims == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		client := hub.NewClient(claims.Subject, claims.Groups, bufferSize)
		h.Register(client)
		defer h.Unregister(client)

		// SSE Headers
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		// Initial connection frame
		connData, _ := json.Marshal(map[string]string{"clientId": client.ID})
		fmt.Fprintf(w, "event: connected\ndata: %s\n\n", string(connData))
		flusher.Flush()

		// Stream loop
		for {
			select {
			case msg := <-client.Send:
				_, err := w.Write(msg)
				if err != nil {
					return
				}
				flusher.Flush()
			case <-client.Done:
				return
			case <-r.Context().Done():
				return
			}
		}
	}
}
