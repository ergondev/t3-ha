package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
	"github.com/ergondev/t3-ha/pkg/supervisor"
)

func main() {
	var (
		namespace     = flag.String("namespace", envOrDefault("T3_HA_NAMESPACE", ""), "Kubernetes namespace for the Lease")
		leaseName     = flag.String("lease-name", envOrDefault("T3_HA_LEASE_NAME", "t3-ha-writer"), "Kubernetes Lease name")
		holderID      = flag.String("holder-id", envOrDefault("POD_NAME", ""), "Unique identity for this supervisor instance")
		leaseDuration = flag.Duration("lease-duration", 15*time.Second, "Lease duration")
		renewInterval = flag.Duration("renew-interval", 5*time.Second, "Lease renewal interval")
		retryPeriod   = flag.Duration("retry-period", 2*time.Second, "Lease acquire retry period")
		stopGrace     = flag.Duration("stop-grace", 10*time.Second, "Grace period between SIGTERM and SIGKILL on child stop")
		probeAddr     = flag.String("probe-addr", envOrDefault("T3_HA_PROBE_ADDR", ":8081"), "HTTP listen address for /healthz and /readyz")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if *namespace == "" {
		if ns, err := k8sclient.ReadNamespaceFile(); err == nil {
			*namespace = ns
		} else {
			*namespace = "default"
		}
	}
	if *holderID == "" {
		host, err := os.Hostname()
		if err != nil {
			logger.Error("failed to determine holder identity", "err", err)
			os.Exit(1)
		}
		*holderID = host
	}

	cmd := flag.Args()
	if len(cmd) == 0 {
		fmt.Fprintln(os.Stderr, "usage: t3-ha-supervisor [flags] -- <command> [args...]")
		os.Exit(2)
	}

	kc, err := k8sclient.NewInCluster()
	if err != nil {
		logger.Error("failed to initialize Kubernetes client", "err", err)
		os.Exit(1)
	}

	sup, err := supervisor.New(supervisor.Config{
		Namespace:       *namespace,
		LeaseName:       *leaseName,
		HolderIdentity:  *holderID,
		LeaseDuration:   *leaseDuration,
		RenewInterval:   *renewInterval,
		RetryPeriod:     *retryPeriod,
		StopGracePeriod: *stopGrace,
		ProbeAddr:       *probeAddr,
		Command:         cmd,
		Logger:          logger,
	}, supervisor.NewK8sLeaseClient(kc))
	if err != nil {
		logger.Error("invalid supervisor configuration", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if err := sup.Run(ctx); err != nil {
		logger.Error("supervisor exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("supervisor exited cleanly")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
