package handler

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/squallchua/go-sse-server/internal/hub"
)

// HealthHandler returns basic status and connection counts.
func HealthHandler(h *hub.Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":      "ok",
			"connections": h.ConnectionCount(),
		})
	}
}

// MetricsHandler returns basic metrics in Prometheus format.
func MetricsHandler(h *hub.Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# HELP sse_connections_total Current number of SSE connections\n")
		fmt.Fprintf(w, "# TYPE sse_connections_total gauge\n")
		fmt.Fprintf(w, "sse_connections_total %d\n", h.ConnectionCount())
	}
}
