package handler

import (
	"encoding/json"
	"net/http"

	"github.com/squall-chua/go-sse-server/internal/hub"
	"github.com/prometheus/client_golang/prometheus"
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

// RegisterMetrics registers custom SSE metrics in the global Prometheus registry.
func RegisterMetrics(h *hub.Hub) {
	connections := prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "sse_connections_total",
			Help: "Current number of SSE connections",
		},
		func() float64 {
			return float64(h.ConnectionCount())
		},
	)
	prometheus.MustRegister(connections)
}
