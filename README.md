# t3-ha

Standard-Kubernetes High-Availability controller, Lease supervisor, WebSocket blue-green relay, and pre-upgrade CSI `VolumeSnapshot` rollback manager for T3 Code.

## Components

- **`cmd/t3-ha-supervisor` (`pkg/supervisor`)**: wraps a single-writer T3 state process behind a `coordination.k8s.io/v1` `Lease`. Enforces fail-closed fencing (`renewDeadline + stopGracePeriod < leaseDuration`, per-instance unique holder identity, local monotonic expiry observation, process-group `SIGTERM` -> bounded grace -> `SIGKILL`, and `/readyz` `503` on lease loss) plus zero-downtime `SIGTERM` drain with clean lease release.
- **`cmd/ws-relay` (`pkg/wsrelay`)**: blue-green HTTP and WebSocket reverse proxy with readiness-checked atomic upstream switchover (`POST /switch`), isolated loopback-only admin listener (or Bearer-token authenticated when non-loopback), dedicated kubelet probe-only listener (`/healthz`, `/readyz`), HTTP `101 Switching Protocols` verification before raw tunneling, graceful connection draining, and bounded `SIGTERM` shutdown.
- **`cmd/t3-ha-snapshot` (`pkg/snapshot`)**: manages pre-upgrade CSI `VolumeSnapshot` resources (`snapshot.storage.k8s.io/v1`), generates collision-free hash-suffixed snapshot names, verifies `status.readyToUse`, prunes only `readyToUse` snapshots while preserving `keep >= 1` and the newly created snapshot, and renders safe `PersistentVolumeClaim` rollback manifests preserving `status.restoreSize`.
- **`deploy/charts/t3-ha`**: Helm chart deploying an active/standby `StatefulSet` (default 2 replicas with `podManagementPolicy: Parallel` on a shared `ReadWriteMany` PVC or `persistence.existingClaim`), `ws-relay` `Deployment` and `Service`, least-privilege per-component ServiceAccounts and RBAC, and an optional pre-upgrade `VolumeSnapshot` hook `Job`.

## Deploying the Writer Container

The default `ghcr.io/ergondev/t3-ha` image bundles `t3-ha-supervisor`, `ws-relay`, and `t3-ha-snapshot`. To run your application under `t3-ha-supervisor`, build an application image that includes `/usr/local/bin/t3-ha-supervisor` alongside your server binary and set `app.image` and `app.command`:

```sh
helm install t3-ha deploy/charts/t3-ha \
  --set app.image.repository=ghcr.io/your-org/t3-server-ha \
  --set app.image.tag=1.0.0 \
  --set 'app.command[0]=/usr/local/bin/t3-server' \
  --set persistence.storageClassName=standard-rwx
```

For single-replica `ReadWriteOnce` volumes, set `--set persistence.mode=perReplica --set 'persistence.accessModes[0]=ReadWriteOnce' --set statefulset.replicas=1`.

## Architecture Invariants

- **Storage-backend agnostic**: uses standard Kubernetes abstractions only (`storageClassName` on `PersistentVolumeClaim`, `volumeSnapshotClassName` via `snapshot.storage.k8s.io/v1` `VolumeSnapshot`, and standard POSIX filesystem mounts). Enforced in CI by `scripts/check-storage-abstraction.sh` and `storage_abstraction_test.go`.
- **Fail-closed active-passive fencing**: `t3-ha-supervisor` enforces `renewDeadline + stopGracePeriod < leaseDuration`, withdraws readiness, and `SIGKILL`s the child process group strictly before the Lease can expire.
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
