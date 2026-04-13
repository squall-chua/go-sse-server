package broker

import (
	"context"
	"sync"
)

// MemoryBroker is an in-memory implementation of the Broadcaster interface.
// It is primarily used for testing or single-node development.
type MemoryBroker struct {
	mu           sync.RWMutex
	subscribers []chan Message
}

// NewMemoryBroker creates a new MemoryBroker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		subscribers: make([]chan Message, 0),
	}
}

// Publish distributes the message to all local subscribers.
func (b *MemoryBroker) Publish(ctx context.Context, msg Message) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscribers {
		// Non-blocking send to avoid stalling on slow subscribers
		select {
		case sub <- msg:
		case <-ctx.Done():
			return ctx.Err()
		default:
			// Buffer full, drop message for this specific subscriber
		}
	}
	return nil
}

// Subscribe registers a new subscriber and returns its message channel.
func (b *MemoryBroker) Subscribe(ctx context.Context) (<-chan Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Using a buffered channel to reduce pressure
	ch := make(chan Message, 100)
	b.subscribers = append(b.subscribers, ch)

	// In a real implementation, we would need to handle cleanup when ctx is done.
	// For MemoryBroker simplicity, we'll keep it as is for now.
	return ch, nil
}

// Close closes all subscriber channels.
func (b *MemoryBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, sub := range b.subscribers {
		close(sub)
	}
	b.subscribers = nil
	return nil
}
