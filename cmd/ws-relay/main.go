package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ergondev/t3-ha/pkg/wsrelay"
)

func main() {
	var (
		listenAddr      = flag.String("listen-addr", envOrDefault("WS_RELAY_LISTEN_ADDR", ":8080"), "Public proxy listen address")
		adminAddr       = flag.String("admin-addr", envOrDefault("WS_RELAY_ADMIN_ADDR", ":8082"), "Admin and probe listen address")
		blueURL         = flag.String("blue-url", envOrDefault("WS_RELAY_BLUE_URL", ""), "Blue upstream base URL")
		greenURL        = flag.String("green-url", envOrDefault("WS_RELAY_GREEN_URL", ""), "Green upstream base URL")
		initialActive   = flag.String("active", envOrDefault("WS_RELAY_ACTIVE", "blue"), "Initial active upstream (blue or green)")
		readyPath       = flag.String("ready-path", envOrDefault("WS_RELAY_READY_PATH", "/readyz"), "Upstream readiness probe path")
		probeTimeout    = flag.Duration("probe-timeout", 3*time.Second, "Upstream readiness probe timeout")
		drainTimeout    = flag.Duration("drain-timeout", 15*time.Second, "Graceful drain timeout for old upstream sessions")
		shutdownTimeout = flag.Duration("shutdown-timeout", 20*time.Second, "Graceful shutdown timeout on SIGTERM")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	upstreams := make(map[string]string)
	if *blueURL != "" {
		upstreams["blue"] = *blueURL
	}
	if *greenURL != "" {
		upstreams["green"] = *greenURL
	}

	relay, err := wsrelay.New(wsrelay.Config{
		Upstreams:       upstreams,
		InitialActive:   *initialActive,
		ReadyPath:       *readyPath,
		ProbeTimeout:    *probeTimeout,
		DrainTimeout:    *drainTimeout,
		ShutdownTimeout: *shutdownTimeout,
		Logger:          logger,
	})
	if err != nil {
		logger.Error("invalid ws-relay configuration", "err", err)
		os.Exit(1)
	}

	proxySrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           relay.ProxyHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	adminSrv := &http.Server{
		Addr:              *adminAddr,
		Handler:           relay.AdminHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("ws-relay proxy listening", "addr", *listenAddr, "active", *initialActive)
		if err := proxySrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		logger.Info("ws-relay admin listening", "addr", *adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	select {
	case <-ctx.Done():
		logger.Info("draining ws-relay on shutdown signal")
	case err := <-errCh:
		logger.Error("ws-relay server error", "err", err)
		os.Exit(1)
	}

	// Flip /readyz to 503 immediately, stop accepting new connections, and drain active sessions.
	relay.BeginDrain()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	_ = proxySrv.Shutdown(shutdownCtx)
	relay.WaitDrain(*shutdownTimeout)
	_ = adminSrv.Shutdown(shutdownCtx)
	logger.Info("ws-relay exited cleanly")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
