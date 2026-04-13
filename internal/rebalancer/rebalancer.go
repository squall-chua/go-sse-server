package rebalancer

import (
	"context"
	"log/slog"
	"math/rand"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/squallchua/go-sse-server/internal/config"
	"github.com/squallchua/go-sse-server/internal/hub"
)

const nodesHashKey = "sse:nodes"

// Rebalancer monitors cluster load and signals the hub to drain clients if overloaded.
type Rebalancer struct {
	redis  *redis.Client
	hub    *hub.Hub
	config *config.Config
}

// NewRebalancer creates a new Rebalancer instance.
func NewRebalancer(r *redis.Client, h *hub.Hub, cfg *config.Config) *Rebalancer {
	return &Rebalancer{
		redis:  r,
		hub:    h,
		config: cfg,
	}
}

// Start begins the load heartbeat and rebalancing check loop.
func (r *Rebalancer) Start(ctx context.Context) {
	ticker := time.NewTicker(r.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			r.heartbeat(ctx)
			r.checkImbalance(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (r *Rebalancer) heartbeat(ctx context.Context) {
	count := r.hub.ConnectionCount()
	err := r.redis.HSet(ctx, nodesHashKey, r.config.NodeID, count).Err()
	if err != nil {
		slog.Error("failed to update heartbeat", "error", err)
	}
	// Refresh TTL for the hash (not for individual fields, but we'll manage)
	r.redis.Expire(ctx, nodesHashKey, 30*time.Second)
}

func (r *Rebalancer) checkImbalance(ctx context.Context) {
	nodes, err := r.redis.HGetAll(ctx, nodesHashKey).Result()
	if err != nil {
		slog.Error("failed to get node states", "error", err)
		return
	}

	total := 0
	max := 0
	maxNode := ""
	nodeCount := len(nodes)

	if nodeCount <= 1 {
		return
	}

	for id, s := range nodes {
		c, _ := strconv.Atoi(s)
		total += c
		if c > max {
			max = c
			maxNode = id
		}
	}

	avg := float64(total) / float64(nodeCount)
	
	// If current node is the most loaded one and exceeds threshold
	if maxNode == r.config.NodeID && float64(max) > avg*r.config.RebalanceThreshold {
		slog.Info("node overloaded, initiating rebalance drain", 
			"current", max, "avg", avg, "threshold", r.config.RebalanceThreshold)
		
		// Add some jitter to reconnection afterMs
		jitter := 1000 + rand.Intn(5000)
		r.hub.DrainClients(r.config.DrainPercent, jitter)
	}
}

// DrainAll signals a full drain, typically called during shutdown.
func (r *Rebalancer) DrainAll(ctx context.Context) {
	r.redis.HDel(ctx, nodesHashKey, r.config.NodeID)
	afterMs := int(r.config.DrainWait.Seconds() * 1000)
	r.hub.DrainAll(afterMs)
	slog.Info("sent reconnect signal to all clients for shutdown")
}
