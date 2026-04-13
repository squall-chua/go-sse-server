package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// RedisBroker implements Broadcaster using Redis Pub/Sub.
type RedisBroker struct {
	Client redis.UniversalClient
}

// NewRedisBroker creates a new RedisBroker.
func NewRedisBroker(addr, password string) (*RedisBroker, error) {
	var client redis.UniversalClient

	if strings.HasPrefix(addr, "redis://") || strings.HasPrefix(addr, "rediss://") {
		// Standalone URL
		opts, err := redis.ParseURL(addr)
		if err != nil {
			return nil, err
		}
		if password != "" {
			opts.Password = password
		}
		client = redis.NewClient(opts)
	} else {
		// Possibly multi-addr for cluster or simple host:port
		addrs := strings.Split(addr, ",")
		client = redis.NewUniversalClient(&redis.UniversalOptions{
			Addrs:    addrs,
			Password: password,
		})
	}

	return &RedisBroker{Client: client}, nil
}

// Publish marshals the message and publishes it to the appropriate Redis channel.
func (b *RedisBroker) Publish(ctx context.Context, msg Message) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	channel := b.getChannelForTarget(msg.Target)
	return b.Client.Publish(ctx, channel, payload).Err()
}

// Subscribe listens to all sse:* channels and forwards messages to the return channel.
func (b *RedisBroker) Subscribe(ctx context.Context) (<-chan Message, error) {
	pubsub := b.Client.PSubscribe(ctx, "sse:*")
	
	// Ensure we can actually subscribe
	_, err := pubsub.Receive(ctx)
	if err != nil {
		return nil, err
	}

	ch := make(chan Message, 100)

	go func() {
		defer close(ch)
		defer pubsub.Close()

		for {
			msg, err := pubsub.ReceiveMessage(ctx)
			if err != nil {
				return // Context cancelled or error
			}

			var m Message
			if err := json.Unmarshal([]byte(msg.Payload), &m); err != nil {
				// Log unmarshal error in real implementation
				continue
			}

			select {
			case ch <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	return ch, nil
}

// Close closes the Redis connection.
func (b *RedisBroker) Close() error {
	return b.Client.Close()
}

func (b *RedisBroker) getChannelForTarget(t Target) string {
	switch t.Mode {
	case Broadcast:
		return "sse:broadcast"
	case Group:
		return fmt.Sprintf("sse:group:%s", strings.ReplaceAll(t.GroupID, ":", "_"))
	case Direct:
		return fmt.Sprintf("sse:client:%s", strings.ReplaceAll(t.ClientID, ":", "_"))
	default:
		return "sse:unknown"
	}
}
