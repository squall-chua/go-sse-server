package rebalancer

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/squall-chua/go-sse-server/internal/broker"
	"github.com/squall-chua/go-sse-server/internal/config"
	"github.com/squall-chua/go-sse-server/internal/hub"
	"github.com/stretchr/testify/assert"
)

func TestRebalancer_Imbalance(t *testing.T) {
	// We'll use a real redis if available or mock it. 
	// For unit test we can use a local redis-mock or similar.
	// Since I don't have a mock library handy, I'll use a minimal integration test approach 
	// if redis is up, otherwise skip.
	
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skip("Redis not available for rebalancer test")
	}
	defer rdb.Del(ctx, nodesHashKey)
	defer rdb.Close()

	cfg := &config.Config{
		NodeID:             "node-test",
		RebalanceThreshold: 1.1,
		DrainPercent:       1.0, // Drain all matching
	}
	
	b := broker.NewMemoryBroker()
	h := hub.NewHub(b)
	
	// Register some clients to mock load
	h.Register(hub.NewClient("c1", nil, 10))
	h.Register(hub.NewClient("c2", nil, 10))

	rb := NewRebalancer(rdb, h, cfg)

	// Mock other nodes in Redis
	rdb.HSet(ctx, nodesHashKey, "node-other", "1").Err()

	// Check imbalance
	// node-test has 2, node-other has 1. Avg is 1.5. 2 > 1.5 * 1.1 (1.65). 
	// So node-test should be overloaded.
	
	rb.checkImbalance(ctx)

	// Connections are drained.
	assert.Equal(t, 2, h.ConnectionCount())
	
	// Let's verify heartbeats
	rb.heartbeat(ctx)
	val, _ := rdb.HGet(ctx, nodesHashKey, "node-test").Result()
	assert.Equal(t, "2", val)
}
