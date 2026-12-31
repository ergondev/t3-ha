# t3-ha

Standard-Kubernetes High-Availability controller, Lease supervisor, WebSocket blue-green relay, and pre-upgrade CSI `VolumeSnapshot` rollback manager for T3 Code.

## Components

- **`cmd/t3-ha-supervisor` (`pkg/supervisor`)**: wraps a single-writer T3 state process behind a `coordination.k8s.io/v1` `Lease`. Enforces fail-closed fencing (`SIGTERM` -> bounded grace -> `SIGKILL` + `/readyz` `503`) on lease loss, and zero-downtime `SIGTERM` drain with clean lease release.
- **`cmd/ws-relay` (`pkg/wsrelay`)**: blue-green HTTP and WebSocket reverse proxy with readiness-checked atomic upstream switchover (`POST /switch`), graceful connection draining for existing sessions, and zero-downtime `SIGTERM` shutdown.
- **`cmd/t3-ha-snapshot` (`pkg/snapshot`)**: manages pre-upgrade CSI `VolumeSnapshot` resources (`snapshot.storage.k8s.io/v1`), verifies `status.readyToUse`, prunes old snapshots, and renders standard `PersistentVolumeClaim` rollback manifests.
- **`deploy/charts/t3-ha`**: Helm chart deploying the `StatefulSet`, `ws-relay` `Deployment` and `Service`, narrowly scoped RBAC, and an optional pre-upgrade `VolumeSnapshot` hook `Job`.

## Architecture Invariants

- **Storage-backend agnostic**: uses standard Kubernetes abstractions only (`storageClassName` on `StatefulSet` `PersistentVolumeClaim`, `volumeSnapshotClassName` via `snapshot.storage.k8s.io/v1` `VolumeSnapshot`, and standard POSIX filesystem mounts). Enforced in CI by `scripts/check-storage-abstraction.sh` and `storage_abstraction_test.go`.
- **Fail-closed active-passive fencing**: `t3-ha-supervisor` withdraws readiness and terminates the child process immediately if lease renewal fails or leadership is lost.
- **Zero-downtime blue-green WebSocket handoff**: `ws-relay` verifies candidate readiness before switching new sessions and drains existing sessions on the previous upstream.

## Development

```sh
./scripts/check-storage-abstraction.sh
go vet ./...
go test -race ./...
go build ./cmd/...
helm lint deploy/charts/t3-ha
```

## License

Apache-2.0. See [LICENSE](./LICENSE).
