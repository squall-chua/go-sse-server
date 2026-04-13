package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/squall-chua/go-sse-server/internal/auth"
	"github.com/squall-chua/go-sse-server/internal/broker"
	"github.com/squall-chua/go-sse-server/internal/hub"
	"github.com/squall-chua/go-sse-server/internal/middleware"
	"github.com/stretchr/testify/assert"
)

func TestPublishHandler(t *testing.T) {
	b := broker.NewMemoryBroker()
	
	t.Run("broadcast succeeds", func(t *testing.T) {
		h := PublishHandler(b, broker.Broadcast)
		
		body, _ := json.Marshal(PublishRequest{
			Event: "test",
			Data:  "payload",
		})
		req := httptest.NewRequest("POST", "/publish/broadcast", bytes.NewBuffer(body))
		w := httptest.NewRecorder()

		h.ServeHTTP(w, req)

		assert.Equal(t, http.StatusAccepted, w.Code)
	})

	t.Run("group succeeds", func(t *testing.T) {
		h := PublishHandler(b, broker.Group)
		
		body, _ := json.Marshal(PublishRequest{
			Event: "test",
			Data:  "payload",
		})
		
		// Use chi to mock URL params
		r := chi.NewRouter()
		r.Post("/publish/group/{name}", h)

		req := httptest.NewRequest("POST", "/publish/group/mygroup", bytes.NewBuffer(body))
		w := httptest.NewRecorder()

		r.ServeHTTP(w, req)

		assert.Equal(t, http.StatusAccepted, w.Code)
	})
}

func TestSSEHandler_Unauthorized(t *testing.T) {
	h := hub.NewHub(broker.NewMemoryBroker())
	handler := SSEHandler(h, 10)

	req := httptest.NewRequest("GET", "/events", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestSSEHandler_Authorized(t *testing.T) {
	h := hub.NewHub(broker.NewMemoryBroker())
	handler := SSEHandler(h, 10)

	req := httptest.NewRequest("GET", "/events", nil)
	claims := &auth.SSEClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "user1"},
	}
	ctx := context.WithValue(req.Context(), middleware.ClaimsContextKey, claims)
	req = req.WithContext(ctx)
	
	w := httptest.NewRecorder()
	
	// We'll use a timeout because SSE handler is blocking
	ctx, cancel := context.WithCancel(req.Context())
	req = req.WithContext(ctx)
	
	go func() {
		// Wait a bit and then cancel the request to stop the handler
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	handler.ServeHTTP(w, req)

	assert.Equal(t, "text/event-stream", w.Header().Get("Content-Type"))
	assert.Contains(t, w.Body.String(), "event: connected")
}
