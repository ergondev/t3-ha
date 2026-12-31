package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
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
		probeAddr       = flag.String("probe-addr", envOrDefault("WS_RELAY_PROBE_ADDR", ":8081"), "Kubelet probe-only listen address (/healthz and /readyz)")
		adminAddr       = flag.String("admin-addr", envOrDefault("WS_RELAY_ADMIN_ADDR", "127.0.0.1:8082"), "Admin listen address (/status and /switch); loopback by default")
		adminToken      = flag.String("admin-token", envOrDefault("WS_RELAY_ADMIN_TOKEN", ""), "Bearer token required for admin endpoints (mandatory when admin-addr is non-loopback)")
		blueURL          = flag.String("blue-url", envOrDefault("WS_RELAY_BLUE_URL", ""), "Blue upstream base URL")
		greenURL         = flag.String("green-url", envOrDefault("WS_RELAY_GREEN_URL", ""), "Green upstream base URL")
		blueProbeURL     = flag.String("blue-probe-url", envOrDefault("WS_RELAY_BLUE_PROBE_URL", ""), "Optional separate probe base URL for blue upstream (defaults to blue-url)")
		greenProbeURL    = flag.String("green-probe-url", envOrDefault("WS_RELAY_GREEN_PROBE_URL", ""), "Optional separate probe base URL for green upstream (defaults to green-url)")
		initialActive    = flag.String("active", envOrDefault("WS_RELAY_ACTIVE", "blue"), "Initial active upstream (blue or green)")
		readyPath        = flag.String("ready-path", envOrDefault("WS_RELAY_READY_PATH", "/readyz"), "Upstream readiness probe path")
		autoFailover         = flag.Bool("auto-failover", envOrDefault("WS_RELAY_AUTO_FAILOVER", "false") == "true", "Automatically follow whichever upstream reports 200 on leader-probe-path")
		leaderProbePath      = flag.String("leader-probe-path", envOrDefault("WS_RELAY_LEADER_PROBE_PATH", "/leaderz"), "Upstream leader probe path used when --auto-failover is enabled")
		failoverInterval     = flag.Duration("failover-interval", 1*time.Second, "Leader probe interval when --auto-failover is enabled")
		failoverRetryTimeout = flag.Duration("failover-retry-timeout", 15*time.Second, "Maximum time to hold and retry pre-response HTTP and WebSocket requests during leader failover")
		probeTimeout         = flag.Duration("probe-timeout", 3*time.Second, "Upstream readiness probe timeout")
		drainTimeout    = flag.Duration("drain-timeout", 15*time.Second, "Graceful drain timeout for old upstream sessions")
		shutdownDelay   = flag.Duration("shutdown-delay", 2*time.Second, "Delay after marking /readyz 503 for endpoint propagation before closing listeners")
		shutdownTimeout = flag.Duration("shutdown-timeout", 18*time.Second, "Total graceful shutdown budget after shutdown-delay (fits inside 30s pod grace)")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if !isLoopbackListenAddr(*adminAddr) && *adminToken == "" {
		logger.Error("refusing to bind admin listener on non-loopback address without WS_RELAY_ADMIN_TOKEN", "admin_addr", *adminAddr)
		os.Exit(1)
	}

	upstreams := make(map[string]string)
	probeURLs := make(map[string]string)
	if *blueURL != "" {
		upstreams["blue"] = *blueURL
		if *blueProbeURL != "" {
			probeURLs["blue"] = *blueProbeURL
		}
	}
	if *greenURL != "" {
		upstreams["green"] = *greenURL
		if *greenProbeURL != "" {
			probeURLs["green"] = *greenProbeURL
		}
	}

	relay, err := wsrelay.New(wsrelay.Config{
		Upstreams:        upstreams,
		ProbeURLs:        probeURLs,
		InitialActive:    *initialActive,
		ReadyPath:        *readyPath,
		AutoFailover:         *autoFailover,
		LeaderProbePath:      *leaderProbePath,
		FailoverInterval:     *failoverInterval,
		FailoverRetryTimeout: *failoverRetryTimeout,
		AdminToken:           *adminToken,
		ProbeTimeout:     *probeTimeout,
		DrainTimeout:     *drainTimeout,
		ShutdownTimeout:  *shutdownTimeout,
		Logger:           logger,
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
	probeSrv := &http.Server{
		Addr:              *probeAddr,
		Handler:           relay.ProbeHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	adminSrv := &http.Server{
		Addr:              *adminAddr,
		Handler:           relay.AdminHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 3)
	go func() {
		logger.Info("ws-relay proxy listening", "addr", *listenAddr, "active", *initialActive)
		if err := proxySrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		logger.Info("ws-relay probe listening", "addr", *probeAddr)
		if err := probeSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		logger.Info("ws-relay admin listening", "addr", *adminAddr, "auth_enabled", *adminToken != "")
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	failoverCtx, stopFailover := context.WithCancel(ctx)
	defer stopFailover()
	if *autoFailover {
		logger.Info("auto-failover enabled", "leader_probe_path", *leaderProbePath, "interval", *failoverInterval, "retry_timeout", *failoverRetryTimeout)
		go relay.RunAutoFailover(failoverCtx)
	}

	select {
	case <-ctx.Done():
		logger.Info("draining ws-relay on shutdown signal")
	case err := <-errCh:
		logger.Error("ws-relay server error", "err", err)
		os.Exit(1)
	}

	stopFailover()

	// Flip /readyz to 503 immediately while continuing to proxy traffic cleanly
	// during shutdown-delay so Kubernetes endpoints propagate without returning 503s.
	relay.MarkNotReady()
	if *shutdownDelay > 0 {
		time.Sleep(*shutdownDelay)
	}
	relay.BeginDrain()

	deadline := time.Now().Add(*shutdownTimeout)
	shutdownCtx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	// Shut down the proxy listener in parallel with WaitDrain so both share the single budget.
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		_ = proxySrv.Shutdown(shutdownCtx)
	}()

	rem := time.Until(deadline)
	if rem < 0 {
		rem = 0
	}
	relay.WaitDrain(rem)
	<-proxyDone

	ctrlCtx, ctrlCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer ctrlCancel()
	_ = adminSrv.Shutdown(ctrlCtx)
	_ = probeSrv.Shutdown(ctrlCtx)
	logger.Info("ws-relay exited cleanly")
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
