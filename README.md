# t3-ha

Standard-Kubernetes High-Availability controller, Lease supervisor, WebSocket blue-green relay, and pre-upgrade CSI `VolumeSnapshot` rollback manager for T3 Code.

## Architecture Invariants

- **Storage-backend agnostic**: uses standard Kubernetes abstractions only (`storageClassName` on `StatefulSet` `PersistentVolumeClaim`, `volumeSnapshotClassName` via `snapshot.storage.k8s.io/v1` `VolumeSnapshot`, and standard POSIX filesystem mounts).
- **Fail-closed active-passive fencing**: `t3-ha-supervisor` guards SQLite/state writers with a `coordination.k8s.io/v1` `Lease` and graceful `SIGTERM` drain.
- **Zero-downtime blue-green WebSocket handoff**: `ws-relay` drains and switches client sessions across rollouts.

## License

Apache-2.0. See [LICENSE](./LICENSE).
