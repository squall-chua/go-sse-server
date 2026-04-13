package hub

import (
	"context"
	"testing"
	"time"

	"github.com/squallchua/go-sse-server/internal/broker"
	"github.com/stretchr/testify/assert"
)

func TestHub_Dispatch(t *testing.T) {
	b := broker.NewMemoryBroker()
	h := NewHub(b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go h.Run(ctx)

	c1 := NewClient("user1", []string{"groupA"}, 10)
	c2 := NewClient("user2", []string{"groupA"}, 10)
	c3 := NewClient("user3", []string{"groupB"}, 10)

	h.Register(c1)
	h.Register(c2)
	h.Register(c3)

	t.Run("broadcast", func(t *testing.T) {
		msg := broker.Message{
			Target: broker.Target{Mode: broker.Broadcast},
			Data:   "hello all",
		}
		b.Publish(ctx, msg)

		// Check all received
		assertReceive(t, c1, "data: hello all\n\n")
		assertReceive(t, c2, "data: hello all\n\n")
		assertReceive(t, c3, "data: hello all\n\n")
	})

	t.Run("group", func(t *testing.T) {
		msg := broker.Message{
			Target: broker.Target{Mode: broker.Group, GroupID: "groupA"},
			Data:   "hello groupA",
		}
		b.Publish(ctx, msg)

		assertReceive(t, c1, "data: hello groupA\n\n")
		assertReceive(t, c2, "data: hello groupA\n\n")
		assertNoReceive(t, c3)
	})

	t.Run("direct", func(t *testing.T) {
		msg := broker.Message{
			Target: broker.Target{Mode: broker.Direct, ClientID: "user3"},
			Data:   "hello user3",
		}
		b.Publish(ctx, msg)

		assertReceive(t, c3, "data: hello user3\n\n")
		assertNoReceive(t, c1)
		assertNoReceive(t, c2)
	})
}

func assertReceive(t *testing.T, c *Client, expected string) {
	select {
	case msg := <-c.Send:
		assert.Equal(t, expected, string(msg))
	case <-time.After(100 * time.Millisecond):
		t.Errorf("failed to receive message for %s", c.ID)
	}
}

func assertNoReceive(t *testing.T, c *Client) {
	select {
	case msg := <-c.Send:
		t.Errorf("unexpected message for %s: %s", c.ID, string(msg))
	case <-time.After(50 * time.Millisecond):
		// success
	}
}
