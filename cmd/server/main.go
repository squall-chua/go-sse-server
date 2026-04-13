package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/squallchua/go-sse-server/internal/broker"
	"github.com/squallchua/go-sse-server/internal/config"
	"github.com/squallchua/go-sse-server/internal/handler"
	"github.com/squallchua/go-sse-server/internal/hub"
	internalMiddleware "github.com/squallchua/go-sse-server/internal/middleware"
	"github.com/squallchua/go-sse-server/internal/rebalancer"
)

func main() {
	// 1. Load Config
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	// 2. Setup Logging
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, opts))
	slog.SetDefault(logger)

	// 3. Init Broker
	var b broker.Broadcaster
	if cfg.RedisURL != "" {
		b, err = broker.NewRedisBroker(cfg.RedisURL)
		if err != nil {
			slog.Error("failed to init redis broker", "error", err)
			os.Exit(1)
		}
	} else {
		slog.Info("using in-memory broker")
		b = broker.NewMemoryBroker()
	}
	defer b.Close()

	// 4. Init Hub
	h := hub.NewHub(b)



	// 6. Setup Routers
	publicRouter := chi.NewRouter()
	publicRouter.Use(middleware.RequestID)
	publicRouter.Use(middleware.RealIP)
	publicRouter.Use(middleware.Logger)
	publicRouter.Use(middleware.Recoverer)
	publicRouter.Use(middleware.Timeout(60 * time.Second))

	publicRouter.Get("/healthz", handler.HealthHandler(h))
	publicRouter.Group(func(r chi.Router) {
		r.Use(internalMiddleware.JWTMiddleware(cfg.JWTSecret))
		r.Get("/events", handler.SSEHandler(h, cfg.ClientBufferSize))
	})

	internalRouter := chi.NewRouter()
	internalRouter.Use(middleware.Logger)
	internalRouter.Use(middleware.Recoverer)
	internalRouter.Get("/metrics", handler.MetricsHandler(h))
	internalRouter.Group(func(r chi.Router) {
		r.Use(internalMiddleware.APIKeyMiddleware(cfg.InternalAPIKey))
		r.Post("/publish/broadcast", handler.PublishHandler(b, broker.Broadcast))
		r.Post("/publish/group/{name}", handler.PublishHandler(b, broker.Group))
		r.Post("/publish/client/{id}", handler.PublishHandler(b, broker.Direct))
	})

	// 7. Servers
	publicServer := &http.Server{
		Addr:    cfg.PublicAddr,
		Handler: publicRouter,
	}

	internalServer := &http.Server{
		Addr:    cfg.InternalAddr,
		Handler: internalRouter,
	}

	// 8. Lifecycle Management
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 9. Init Rebalancer
	if redisBroker, ok := b.(*broker.RedisBroker); ok {
		rb := rebalancer.NewRebalancer(redisBroker.Client, h, cfg)
		go rb.Start(ctx)
		slog.Info("rebalancer started")
	}

	// Start Hub
	go func() {
		if err := h.Run(ctx); err != nil {
			slog.Error("hub execution failed", "error", err)
		}
	}()

	// Start Public Server
	go func() {
		slog.Info("starting public server", "addr", cfg.PublicAddr)
		if err := publicServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("public server failed", "error", err)
		}
	}()

	// Start Internal Server
	go func() {
		slog.Info("starting internal server", "addr", cfg.InternalAddr)
		if err := internalServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("internal server failed", "error", err)
		}
	}()

	// 9. REBALANCER (Simplified start for now as we need redis client visibility)
	// We'll Skip rebalancer start for a second to fix the redis client exposure if needed
	// But according to plan we should have it.

	// 10. Wait for Shutdown Signal
	<-ctx.Done()
	slog.Info("shutting down...")

	// 11. Drain Phase
	drainCtx, drainCancel := context.WithTimeout(context.Background(), cfg.DrainWait+cfg.ShutdownTimeout)
	defer drainCancel()

	// In a complete implementation, we'd trigger rebalancer.DrainAll(drainCtx) here
	h.DrainAll(int(cfg.DrainWait.Seconds() * 1000))
	time.Sleep(cfg.DrainWait) // Wait for clients to disconnect

	// 12. Shutdown Servers
	publicServer.Shutdown(drainCtx)
	internalServer.Shutdown(drainCtx)

	slog.Info("shutdown complete")
}
