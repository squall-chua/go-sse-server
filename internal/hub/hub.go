package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"

	"github.com/squall-chua/go-sse-server/internal/broker"
	"go.uber.org/zap"
)

// Hub manages the active SSE connections and cross-node message routing.
type Hub struct {
	clients     sync.Map // map[string]*Client (Direct ID -> Client)
	groups      sync.Map // map[string]*sync.Map (Group ID -> map[*Client]struct{})
	broker      broker.Broadcaster
	clientCount int64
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
	atomic.AddInt64(&h.clientCount, 1)
	for _, group := range c.Groups {
		gMap, _ := h.groups.LoadOrStore(group, &sync.Map{})
		gMap.(*sync.Map).Store(c, struct{}{})
	}
	zap.S().Infow("client registered", "id", c.ID, "groups", c.Groups)
}

// Unregister removes a client from the hub and groups.
func (h *Hub) Unregister(c *Client) {
	if _, loaded := h.clients.LoadAndDelete(c.ID); loaded {
		atomic.AddInt64(&h.clientCount, -1)
	}
	for _, group := range c.Groups {
		if gMap, ok := h.groups.Load(group); ok {
			gMap.(*sync.Map).Delete(c)
		}
	}
	zap.S().Infow("client unregistered", "id", c.ID)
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
	payload, _ := json.Marshal(map[string]interface{}{
		"event": event,
		"data":  data,
	})
	return []byte(fmt.Sprintf("data: %s\n\n", string(payload)))
}

// ConnectionCount returns the total number of connected clients.
func (h *Hub) ConnectionCount() int {
	return int(atomic.LoadInt64(&h.clientCount))
}

// DrainClients sends a reconnect event to a specific percentage of clients.
func (h *Hub) DrainClients(percent float64, afterMs int) {
	var allClients []*Client
	h.clients.Range(func(_, value interface{}) bool {
		allClients = append(allClients, value.(*Client))
		return true
	})

	total := len(allClients)
	numToDrain := int(float64(total) * percent)

	// Shuffle clients to pick random ones fairly
	rand.Shuffle(total, func(i, j int) {
		allClients[i], allClients[j] = allClients[j], allClients[i]
	})

	for i := 0; i < numToDrain; i++ {
		allClients[i].SendReconnect(afterMs)
	}
}

// DrainAll sends a reconnect event to all clients.
func (h *Hub) DrainAll(afterMs int) {
	h.clients.Range(func(key, value interface{}) bool {
		value.(*Client).SendReconnect(afterMs)
		return true
	})
}
