package hub

import (
	"fmt"
)

// Client represents a connected SSE client.
type Client struct {
	ID     string
	Groups []string
	Send   chan []byte
	Done   chan struct{}
}

// NewClient creates a new Client with a buffered send channel.
func NewClient(id string, groups []string, bufferSize int) *Client {
	return &Client{
		ID:     id,
		Groups: groups,
		Send:   make(chan []byte, bufferSize),
		Done:   make(chan struct{}),
	}
}

// Write attempts a non-blocking send to the client.
// Returns false if the buffer is full.
func (c *Client) Write(payload []byte) bool {
	select {
	case c.Send <- payload:
		return true
	default:
		return false
	}
}

// SendReconnect sends a directive to the client to reconnect.
func (c *Client) SendReconnect(afterMs int) bool {
	msg := fmt.Sprintf("event: reconnect\ndata: {\"after\": %d}\n\n", afterMs)
	return c.Write([]byte(msg))
}

// Close closes the done channel to signal termination.
func (c *Client) Close() {
	select {
	case <-c.Done:
		// already closed
	default:
		close(c.Done)
	}
}
