package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/squall-chua/go-sse-server/internal/broker"
	"github.com/squall-chua/go-sse-server/internal/config"
	"github.com/squall-chua/go-sse-server/internal/handler"
	"github.com/squall-chua/go-sse-server/internal/hub"
	internalMiddleware "github.com/squall-chua/go-sse-server/internal/middleware"
	"github.com/squall-chua/go-sse-server/internal/rebalancer"
	"go.uber.org/zap"
)

func main() {
	// 1. Load Config
	cfg, err := config.Load()
	if err != nil {
		zap.S().Errorw("failed to load config", "error", err)
		os.Exit(1)
	}

	// 2. Setup Logging
	logger, _ := zap.NewProduction()
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	// 3. Init Broker
	var b broker.Broadcaster
	if cfg.RedisURL != "" {
		b, err = broker.NewRedisBroker(cfg.RedisURL, cfg.RedisPassword)
		if err != nil {
			zap.S().Errorw("failed to init redis broker", "error", err)
			os.Exit(1)
		}
	} else {
		zap.S().Infow("using in-memory broker")
		b = broker.NewMemoryBroker()
	}
	defer b.Close()

	// 4. Init Hub
	h := hub.NewHub(b)

	// 5. Setup Routers
	publicRouter := chi.NewRouter()
	publicRouter.Use(internalMiddleware.CORSMiddleware(cfg.AllowedOrigin))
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
	internalRouter.Use(internalMiddleware.CORSMiddleware(cfg.AllowedOrigin))
	internalRouter.Use(middleware.Logger)
	internalRouter.Use(middleware.Recoverer)
	internalRouter.Group(func(r chi.Router) {
		r.Use(internalMiddleware.APIKeyMiddleware(cfg.InternalAPIKey))
		r.Post("/publish/broadcast", handler.PublishHandler(b, broker.Broadcast))
		r.Post("/publish/group/{name}", handler.PublishHandler(b, broker.Group))
		r.Post("/publish/client/{id}", handler.PublishHandler(b, broker.Direct))
		r.Get("/metrics", promhttp.Handler().ServeHTTP)
	})

	// 6. Servers
	publicServer := &http.Server{
		Addr:    cfg.PublicAddr,
		Handler: publicRouter,
	}

	internalServer := &http.Server{
		Addr:    cfg.InternalAddr,
		Handler: internalRouter,
	}

	// 7. Lifecycle Management
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 8. Init Rebalancer
	if redisBroker, ok := b.(*broker.RedisBroker); ok {
		rb := rebalancer.NewRebalancer(redisBroker.Client, h, cfg)
		go rb.Start(ctx)
		zap.S().Infow("rebalancer started")
	}

	// Start Hub
	go func() {
		if err := h.Run(ctx); err != nil {
			zap.S().Errorw("hub execution failed", "error", err)
		}
	}()

	// Start Public Server
	go func() {
		zap.S().Infow("starting public server", "addr", cfg.PublicAddr)
		if err := publicServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			zap.S().Errorw("public server failed", "error", err)
		}
	}()

	// 7. Register Global Metrics
	handler.RegisterMetrics(h)

	// 8. Internal Server (Publish & Metrics)
	go func() {
		zap.S().Infow("starting internal server", "addr", cfg.InternalAddr)
		if err := internalServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			zap.S().Errorw("internal server failed", "error", err)
		}
	}()

	// 9. Wait for Shutdown Signal
	<-ctx.Done()
	zap.S().Infow("shutting down...")

	// 10. Shutdown Servers (Stops accepting new connections)
	drainCtx, drainCancel := context.WithTimeout(context.Background(), cfg.DrainWait+cfg.ShutdownTimeout)
	defer drainCancel()

	zap.S().Infow("stopping listeners...")
	
	// Create a channel to wait for both shutdowns
	done := make(chan struct{})
	go func() {
		// Shutdown both servers
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := publicServer.Shutdown(drainCtx); err != nil {
				zap.S().Errorw("public server shutdown error", "error", err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := internalServer.Shutdown(drainCtx); err != nil {
				zap.S().Errorw("internal server shutdown error", "error", err)
			}
		}()
		wg.Wait()
		close(done)
	}()

	// 11. Drain Phase (Signal existing clients to reconnect elsewhere)
	zap.S().Infow("draining existing clients...", "wait", cfg.DrainWait)
	h.DrainAll(int(cfg.DrainWait.Seconds() * 1000))

	select {
	case <-done:
		zap.S().Infow("shutdown complete")
	case <-drainCtx.Done():
		zap.S().Warnw("shutdown timed out, forcing exit")
	}
}
