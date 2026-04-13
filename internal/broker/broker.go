package broker

import (
	"context"
)

// TargetMode defines the scope of an SSE event.
type TargetMode int

const (
	// Broadcast sends to all connected clients.
	Broadcast TargetMode = iota
	// Group sends to a named group of clients.
	Group
	// Direct sends to a specific client by ID.
	Direct
)

// Target specifies the destination for a message.
type Target struct {
	Mode     TargetMode
	GroupID  string // used when Mode == Group
	ClientID string // used when Mode == Direct
}

// Message represents an SSE event with routing information.
type Message struct {
	Target Target
	Event  string // optional SSE event name
	Data   string // payload
}

// Broadcaster is the interface for cross-node message delivery.
type Broadcaster interface {
	// Publish sends a message to the broker.
	Publish(ctx context.Context, msg Message) error
	// Subscribe returns a channel of messages from the broker.
	Subscribe(ctx context.Context) (<-chan Message, error)
	// Close shuts down the broadcaster.
	Close() error
}
