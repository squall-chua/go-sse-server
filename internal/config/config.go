package config

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
)

// Config represents the application configuration.
type Config struct {
	PublicAddr         string
	InternalAddr       string
	RedisURL           string
	RedisPassword      string
	JWTSecret          string
	InternalAPIKey     string
	AllowedOrigin      string
	ClientBufferSize   int
	ShutdownTimeout    time.Duration
	DrainWait          time.Duration
	RebalanceThreshold float64
	DrainPercent       float64
	HeartbeatInterval  time.Duration
	NodeID             string
}

// Load loads the configuration from command-line flags.
func Load() (*Config, error) {
	cfg := &Config{}

	flag.StringVar(&cfg.PublicAddr, "public-addr", ":8080", "Public service address for SSE")
	flag.StringVar(&cfg.InternalAddr, "internal-addr", ":8081", "Internal address for publish API")
	flag.StringVar(&cfg.RedisURL, "redis-url", "redis://localhost:6379", "Redis connection URL")
	flag.StringVar(&cfg.RedisPassword, "redis-password", getEnv("REDIS_PASSWORD", ""), "Redis password")
	flag.StringVar(&cfg.JWTSecret, "jwt-secret", "", "Secret for JWT validation (required)")
	flag.StringVar(&cfg.InternalAPIKey, "internal-api-key", getEnv("INTERNAL_API_KEY", "internal-api-key-secret"), "API Key for internal publish API")
	flag.StringVar(&cfg.AllowedOrigin, "allowed-origin", getEnv("ALLOWED_ORIGIN", "*"), "CORS allowed origin")
	flag.IntVar(&cfg.ClientBufferSize, "client-buffer-size", 100, "Client message buffer size")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 30*time.Second, "Graceful shutdown timeout")
	flag.DurationVar(&cfg.DrainWait, "drain-wait", 5*time.Second, "Time to wait for clients to drain during shutdown")
	flag.Float64Var(&cfg.RebalanceThreshold, "rebalance-threshold", 1.5, "Node load threshold for rebalancing")
	flag.Float64Var(&cfg.DrainPercent, "drain-percent", 0.20, "Percentage of clients to drain during rebalance")
	flag.DurationVar(&cfg.HeartbeatInterval, "heartbeat-interval", 10*time.Second, "Interval for node heartbeats")
	flag.StringVar(&cfg.NodeID, "node-id", "", "Unique ID for this node (defaults to hostname-suffix)")

	flag.Parse()

	// If NodeID is not provided, generate a unique one based on hostname
	if cfg.NodeID == "" {
		cfg.NodeID = fmt.Sprintf("%s-%s", getHostname(), uniqueID())
	}

	// Validation
	if cfg.JWTSecret == "" {
		return nil, fmt.Errorf("jwt-secret is required")
	}
	if cfg.InternalAPIKey == "" {
		return nil, fmt.Errorf("internal-api-key is required")
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getHostname() string {
	name, err := os.Hostname()
	if err != nil {
		return "localhost"
	}
	return name
}

func uniqueID() string {
	// Use a UUID suffix for guaranteed uniqueness even on the same host
	id, err := uuid.NewRandom()
	if err != nil {
		// Fallback to timestamp if UUID fails (highly unlikely)
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return id.String()[:8]
}
