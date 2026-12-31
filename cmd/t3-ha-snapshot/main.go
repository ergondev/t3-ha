package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
	"github.com/ergondev/t3-ha/pkg/snapshot"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	subcmd := os.Args[1]
	fs := flag.NewFlagSet(subcmd, flag.ExitOnError)
	namespace := fs.String("namespace", envOrDefault("T3_HA_NAMESPACE", ""), "Kubernetes namespace")
	pvcName := fs.String("pvc-name", envOrDefault("T3_HA_PVC_NAME", ""), "Source PersistentVolumeClaim name")
	snapshotClass := fs.String("snapshot-class", envOrDefault("T3_HA_SNAPSHOT_CLASS", ""), "CSI VolumeSnapshotClass name")
	snapshotName := fs.String("snapshot-name", "", "Explicit VolumeSnapshot name")
	keep := fs.Int("keep", 3, "Number of readyToUse pre-upgrade snapshots to retain during prune (>= 1)")
	timeout := fs.Duration("timeout", 5*time.Minute, "Timeout waiting for snapshot readyToUse")
	pollInterval := fs.Duration("poll-interval", 2*time.Second, "Poll interval waiting for snapshot readyToUse")
	storageClass := fs.String("storage-class", "", "StorageClassName for rollback PVC manifest")
	targetPVC := fs.String("target-pvc", "", "Target PVC name for rollback manifest")
	accessMode := fs.String("access-mode", "ReadWriteMany", "AccessMode for rollback PVC manifest (default ReadWriteMany)")
	size := fs.String("size", "", "Requested storage size for rollback PVC manifest")
	restoreSize := fs.String("restore-size", "", "Explicit restore size for rollback PVC manifest (skips cluster VolumeSnapshot lookup)")
	_ = fs.Parse(os.Args[2:])

	if *namespace == "" {
		if ns, err := k8sclient.ReadNamespaceFile(); err == nil {
			*namespace = ns
		} else {
			*namespace = "default"
		}
	}

	if subcmd == "rollback-manifest" {
		opts := snapshot.RollbackPVCOptions{
			Namespace:        *namespace,
			TargetPVCName:    *targetPVC,
			SnapshotName:     *snapshotName,
			StorageClassName: *storageClass,
			AccessMode:       *accessMode,
			Size:             *size,
			RestoreSize:      *restoreSize,
		}
		if opts.Size == "" && opts.RestoreSize == "" {
			if *snapshotName == "" {
				logger.Error("snapshot-name is required to look up restoreSize (or pass --restore-size / --size explicitly)")
				os.Exit(1)
			}
			kc, err := k8sclient.NewInCluster()
			if err != nil {
				logger.Error("failed to initialize Kubernetes client for restoreSize lookup; pass --restore-size explicitly to render offline", "err", err)
				os.Exit(1)
			}
			sc := snapshot.NewK8sSnapshotClient(kc)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			snap, err := sc.Get(ctx, *namespace, *snapshotName)
			cancel()
			if err != nil {
				logger.Error("failed to fetch VolumeSnapshot for restoreSize lookup; pass --restore-size explicitly to override", "snapshot", *snapshotName, "err", err)
				os.Exit(1)
			}
			if snap.Status == nil || snap.Status.RestoreSize == "" {
				logger.Error("VolumeSnapshot status.restoreSize is empty; pass --restore-size explicitly to override", "snapshot", *snapshotName)
				os.Exit(1)
			}
			opts.RestoreSize = snap.Status.RestoreSize
		}
		manifest, err := snapshot.RenderRollbackPVCManifest(opts)
		if err != nil {
			logger.Error("failed to render rollback manifest", "err", err)
			os.Exit(1)
		}
		fmt.Print(manifest)
		return
	}

	kc, err := k8sclient.NewInCluster()
	if err != nil {
		logger.Error("failed to initialize Kubernetes client", "err", err)
		os.Exit(1)
	}
	mgr, err := snapshot.NewManager(snapshot.NewK8sSnapshotClient(kc))
	if err != nil {
		logger.Error("failed to initialize snapshot manager", "err", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch subcmd {
	case "create":
		snap, err := mgr.CreatePreUpgrade(ctx, snapshot.CreateOptions{
			Namespace:               *namespace,
			PVCName:                 *pvcName,
			VolumeSnapshotClassName: *snapshotClass,
			SnapshotName:            *snapshotName,
		})
		if err != nil {
			logger.Error("failed to create pre-upgrade snapshot", "err", err)
			os.Exit(1)
		}
		logger.Info("created pre-upgrade snapshot", "name", snap.Metadata.Name, "pvc", *pvcName)
		readySnap, err := mgr.WaitReady(ctx, *namespace, snap.Metadata.Name, *pollInterval)
		if err != nil {
			logger.Error("snapshot did not become ready", "name", snap.Metadata.Name, "err", err)
			os.Exit(1)
		}
		restoreSize := ""
		if readySnap.Status != nil {
			restoreSize = readySnap.Status.RestoreSize
		}
		logger.Info("snapshot readyToUse=true", "name", snap.Metadata.Name, "restoreSize", restoreSize)
		if *keep >= 1 {
			deleted, err := mgr.PruneOld(ctx, *namespace, *pvcName, *keep, snap.Metadata.Name)
			if err != nil {
				logger.Warn("snapshot pruning failed", "err", err)
			} else if len(deleted) > 0 {
				logger.Info("pruned old snapshots", "deleted", deleted)
			}
		}

	case "verify":
		if _, err := mgr.WaitReady(ctx, *namespace, *snapshotName, *pollInterval); err != nil {
			logger.Error("snapshot verification failed", "name", *snapshotName, "err", err)
			os.Exit(1)
		}
		logger.Info("snapshot verified ready", "name", *snapshotName)

	case "prune":
		deleted, err := mgr.PruneOld(ctx, *namespace, *pvcName, *keep)
		if err != nil {
			logger.Error("snapshot prune failed", "err", err)
			os.Exit(1)
		}
		logger.Info("snapshot prune complete", "deleted", deleted)

	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: t3-ha-snapshot <create|verify|prune|rollback-manifest> [flags]")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
