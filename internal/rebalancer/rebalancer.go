package rebalancer

import (
	"context"
	"math/rand"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/squall-chua/go-sse-server/internal/config"
	"github.com/squall-chua/go-sse-server/internal/hub"
	"go.uber.org/zap"
)

const nodesHashKey = "sse:nodes"

// Rebalancer monitors cluster load and signals the hub to drain clients if overloaded.
type Rebalancer struct {
	redis  redis.UniversalClient
	hub    *hub.Hub
	config *config.Config
}

// NewRebalancer creates a new Rebalancer instance.
func NewRebalancer(r redis.UniversalClient, h *hub.Hub, cfg *config.Config) *Rebalancer {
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
		zap.S().Errorw("failed to update heartbeat", "error", err)
	}
	// Refresh TTL for the hash (not for individual fields, but we'll manage)
	r.redis.Expire(ctx, nodesHashKey, 30*time.Second)
}

func (r *Rebalancer) checkImbalance(ctx context.Context) {
	nodes, err := r.redis.HGetAll(ctx, nodesHashKey).Result()
	if err != nil {
		zap.S().Errorw("failed to get node states", "error", err)
		return
	}

	total := 0
	max := 0
	min := -1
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
		if min == -1 || c < min {
			min = c
		}
	}

	avg := float64(total) / float64(nodeCount)
	
	// Better rebalancing decision:
	// 1. Is this node significantly more loaded than the least loaded node?
	// 2. Is the absolute gap large enough to justify a rebalance (e.g. > 50 clients)?
	const minRebalanceGap = 50
	
	isMostLoaded := maxNode == r.config.NodeID
	ratioToMin := 1.0
	if min > 0 {
		ratioToMin = float64(max) / float64(min)
	} else if max > 0 {
		ratioToMin = 100.0 // Arbitrary high value if min is 0
	}

	if isMostLoaded && ratioToMin > r.config.RebalanceThreshold && (max-min) > minRebalanceGap {
		zap.S().Infow("node overloaded, initiating rebalance drain", 
			"current", max, "min", min, "avg", avg, "ratioToMin", ratioToMin)
		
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
	zap.S().Infow("sent reconnect signal to all clients for shutdown")
}
