package hub

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"

	"github.com/squallchua/go-sse-server/internal/broker"
)

// Hub manages the active SSE connections and cross-node message routing.
type Hub struct {
	clients sync.Map // map[string]*Client (Direct ID -> Client)
	groups  sync.Map // map[string]*sync.Map (Group ID -> map[*Client]struct{})
	broker  broker.Broadcaster
}

// NewHub creates a new Hub instance.
func NewHub(b broker.Broadcaster) *Hub {
	return &Hub{
		broker: b,
	}
}

// Register adds a client to the hub and its associated groups.
func (h *Hub) Register(c *Client) {
	h.clients.Store(c.ID, c)
	for _, group := range c.Groups {
		gMap, _ := h.groups.LoadOrStore(group, &sync.Map{})
		gMap.(*sync.Map).Store(c, struct{}{})
	}
	slog.Info("client registered", "id", c.ID, "groups", c.Groups)
}

// Unregister removes a client from the hub and groups.
func (h *Hub) Unregister(c *Client) {
	h.clients.Delete(c.ID)
	for _, group := range c.Groups {
		if gMap, ok := h.groups.Load(group); ok {
			gMap.(*sync.Map).Delete(c)
		}
	}
	slog.Info("client unregistered", "id", c.ID)
}

// Run starts the broker subscription loop and message dispatching.
func (h *Hub) Run(ctx context.Context) error {
	msgChan, err := h.broker.Subscribe(ctx)
	if err != nil {
		return err
	}

	for {
		select {
		case msg, ok := <-msgChan:
			if !ok {
				return nil
			}
			h.dispatch(msg)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *Hub) dispatch(msg broker.Message) {
	payload := h.formatSSE(msg.Event, msg.Data)

	switch msg.Target.Mode {
	case broker.Broadcast:
		h.clients.Range(func(key, value interface{}) bool {
			value.(*Client).Write(payload)
			return true
		})
	case broker.Group:
		if gMap, ok := h.groups.Load(msg.Target.GroupID); ok {
			gMap.(*sync.Map).Range(func(key, value interface{}) bool {
				key.(*Client).Write(payload)
				return true
			})
		}
	case broker.Direct:
		if c, ok := h.clients.Load(msg.Target.ClientID); ok {
			c.(*Client).Write(payload)
		}
	}
}

func (h *Hub) formatSSE(event, data string) []byte {
	out := ""
	if event != "" {
		out += fmt.Sprintf("event: %s\n", event)
	}
	out += fmt.Sprintf("data: %s\n\n", data)
	return []byte(out)
}

// ConnectionCount returns the total number of connected clients.
func (h *Hub) ConnectionCount() int {
	count := 0
	h.clients.Range(func(_, _ interface{}) bool {
		count++
		return true
	})
	return count
}

// DrainClients sends a reconnect event to a percentage of random clients.
func (h *Hub) DrainClients(percent float64, afterMs int) {
	h.clients.Range(func(key, value interface{}) bool {
		if rand.Float64() < percent {
			value.(*Client).SendReconnect(afterMs)
		}
		return true
	})
}

// DrainAll sends a reconnect event to all clients.
func (h *Hub) DrainAll(afterMs int) {
	h.clients.Range(func(key, value interface{}) bool {
		value.(*Client).SendReconnect(afterMs)
		return true
	})
}
