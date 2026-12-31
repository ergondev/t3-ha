package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
)

const (
	// VolumeSnapshotAPIVersion is the standard Kubernetes CSI VolumeSnapshot API version.
	VolumeSnapshotAPIVersion = "snapshot.storage.k8s.io/v1"
	// VolumeSnapshotKind is the standard Kubernetes CSI VolumeSnapshot resource kind.
	VolumeSnapshotKind = "VolumeSnapshot"

	LabelManagedBy = "app.kubernetes.io/managed-by"
	LabelPVC       = "t3-ha.ergondev.io/pvc"
	LabelPurpose   = "t3-ha.ergondev.io/purpose"
	PurposePreUp   = "pre-upgrade"
)

// ObjectMeta mirrors the subset of Kubernetes ObjectMeta used for VolumeSnapshots.
type ObjectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
}

// VolumeSnapshotSource mirrors snapshot.storage.k8s.io/v1 VolumeSnapshotSource.
type VolumeSnapshotSource struct {
	PersistentVolumeClaimName *string `json:"persistentVolumeClaimName,omitempty"`
	VolumeSnapshotContentName *string `json:"volumeSnapshotContentName,omitempty"`
}

// VolumeSnapshotSpec mirrors snapshot.storage.k8s.io/v1 VolumeSnapshotSpec.
type VolumeSnapshotSpec struct {
	Source                  VolumeSnapshotSource `json:"source"`
	VolumeSnapshotClassName *string              `json:"volumeSnapshotClassName,omitempty"`
}

// VolumeSnapshotError mirrors snapshot.storage.k8s.io/v1 VolumeSnapshotError.
type VolumeSnapshotError struct {
	Time    string `json:"time,omitempty"`
	Message string `json:"message,omitempty"`
}

// VolumeSnapshotStatus mirrors snapshot.storage.k8s.io/v1 VolumeSnapshotStatus.
type VolumeSnapshotStatus struct {
	ReadyToUse  *bool                `json:"readyToUse,omitempty"`
	RestoreSize string               `json:"restoreSize,omitempty"`
	Error       *VolumeSnapshotError `json:"error,omitempty"`
}

// VolumeSnapshot mirrors snapshot.storage.k8s.io/v1 VolumeSnapshot.
type VolumeSnapshot struct {
	APIVersion string                `json:"apiVersion,omitempty"`
	Kind       string                `json:"kind,omitempty"`
	Metadata   ObjectMeta            `json:"metadata"`
	Spec       VolumeSnapshotSpec    `json:"spec"`
	Status     *VolumeSnapshotStatus `json:"status,omitempty"`
}

// VolumeSnapshotList mirrors snapshot.storage.k8s.io/v1 VolumeSnapshotList.
type VolumeSnapshotList struct {
	APIVersion string           `json:"apiVersion,omitempty"`
	Kind       string           `json:"kind,omitempty"`
	Items      []VolumeSnapshot `json:"items"`
}

// SnapshotClient abstracts CRUD operations on standard CSI VolumeSnapshot resources.
type SnapshotClient interface {
	Get(ctx context.Context, namespace, name string) (*VolumeSnapshot, error)
	Create(ctx context.Context, snap *VolumeSnapshot) (*VolumeSnapshot, error)
	List(ctx context.Context, namespace, labelSelector string) (*VolumeSnapshotList, error)
	Delete(ctx context.Context, namespace, name string) error
}

// K8sSnapshotClient implements SnapshotClient using the Kubernetes REST API.
type K8sSnapshotClient struct {
	client *k8sclient.Client
}

// NewK8sSnapshotClient creates a K8sSnapshotClient backed by client.
func NewK8sSnapshotClient(client *k8sclient.Client) *K8sSnapshotClient {
	return &K8sSnapshotClient{client: client}
}

func snapshotCollectionPath(namespace string) string {
	return fmt.Sprintf("/apis/snapshot.storage.k8s.io/v1/namespaces/%s/volumesnapshots", url.PathEscape(namespace))
}

func snapshotItemPath(namespace, name string) string {
	return fmt.Sprintf("%s/%s", snapshotCollectionPath(namespace), url.PathEscape(name))
}

// Get fetches a VolumeSnapshot by namespace and name.
func (c *K8sSnapshotClient) Get(ctx context.Context, namespace, name string) (*VolumeSnapshot, error) {
	var out VolumeSnapshot
	if err := c.client.DoJSON(ctx, http.MethodGet, snapshotItemPath(namespace, name), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Create creates a new VolumeSnapshot.
func (c *K8sSnapshotClient) Create(ctx context.Context, snap *VolumeSnapshot) (*VolumeSnapshot, error) {
	req := *snap
	req.APIVersion = VolumeSnapshotAPIVersion
	req.Kind = VolumeSnapshotKind
	var out VolumeSnapshot
	if err := c.client.DoJSON(ctx, http.MethodPost, snapshotCollectionPath(snap.Metadata.Namespace), &req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// List returns VolumeSnapshots in namespace matching labelSelector (if non-empty).
func (c *K8sSnapshotClient) List(ctx context.Context, namespace, labelSelector string) (*VolumeSnapshotList, error) {
	path := snapshotCollectionPath(namespace)
	if labelSelector != "" {
		path += "?labelSelector=" + url.QueryEscape(labelSelector)
	}
	var out VolumeSnapshotList
	if err := c.client.DoJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes a VolumeSnapshot by namespace and name.
func (c *K8sSnapshotClient) Delete(ctx context.Context, namespace, name string) error {
	return c.client.DoJSON(ctx, http.MethodDelete, snapshotItemPath(namespace, name), nil, nil)
}

// Manager coordinates pre-upgrade CSI VolumeSnapshots, readiness checks,
// retention pruning, and rollback PVC manifest rendering.
type Manager struct {
	client SnapshotClient
	now    func() time.Time
}

// NewManager creates a Manager using client.
func NewManager(client SnapshotClient) (*Manager, error) {
	if client == nil {
		return nil, errors.New("snapshot: SnapshotClient is required")
	}
	return &Manager{
		client: client,
		now:    time.Now,
	}, nil
}

// CreateOptions configures a pre-upgrade VolumeSnapshot.
type CreateOptions struct {
	Namespace               string
	PVCName                 string
	VolumeSnapshotClassName string
	SnapshotName            string
	ExtraLabels             map[string]string
}

// CreatePreUpgrade creates a standard CSI VolumeSnapshot for the target PVC.
func (m *Manager) CreatePreUpgrade(ctx context.Context, opts CreateOptions) (*VolumeSnapshot, error) {
	if opts.Namespace == "" {
		return nil, errors.New("snapshot: Namespace is required")
	}
	if opts.PVCName == "" {
		return nil, errors.New("snapshot: PVCName is required")
	}
	name := opts.SnapshotName
	if name == "" {
		ts := m.now().UTC().Format("20060102-150405")
		name = formatPreUpgradeSnapshotName(opts.PVCName, ts)
	}
	labels := map[string]string{
		LabelManagedBy: "t3-ha",
		LabelPVC:       formatLabelValue(opts.PVCName),
		LabelPurpose:   PurposePreUp,
	}
	for k, v := range opts.ExtraLabels {
		labels[k] = formatLabelValue(v)
	}

	pvc := opts.PVCName
	spec := VolumeSnapshotSpec{
		Source: VolumeSnapshotSource{
			PersistentVolumeClaimName: &pvc,
		},
	}
	if opts.VolumeSnapshotClassName != "" {
		cls := opts.VolumeSnapshotClassName
		spec.VolumeSnapshotClassName = &cls
	}

	return m.client.Create(ctx, &VolumeSnapshot{
		APIVersion: VolumeSnapshotAPIVersion,
		Kind:       VolumeSnapshotKind,
		Metadata: ObjectMeta{
			Name:              name,
			Namespace:         opts.Namespace,
			Labels:            labels,
			CreationTimestamp: m.now().UTC().Format(time.RFC3339),
		},
		Spec: spec,
	})
}

// WaitReady polls a VolumeSnapshot until status.readyToUse is true, status.error
// is populated, or ctx expires.
func (m *Manager) WaitReady(ctx context.Context, namespace, name string, pollInterval time.Duration) (*VolumeSnapshot, error) {
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	for {
		snap, err := m.client.Get(ctx, namespace, name)
		if err != nil {
			return nil, err
		}
		if snap.Status != nil {
			if snap.Status.Error != nil && snap.Status.Error.Message != "" {
				return snap, fmt.Errorf("snapshot %s/%s failed: %s", namespace, name, snap.Status.Error.Message)
			}
			if snap.Status.ReadyToUse != nil && *snap.Status.ReadyToUse {
				return snap, nil
			}
		}

		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("snapshot %s/%s not ready: %w", namespace, name, ctx.Err())
		case <-timer.C:
		}
	}
}

// PruneOld keeps the newest keep readyToUse pre-upgrade VolumeSnapshots for pvcName
// and deletes older readyToUse snapshots, never deleting any snapshot listed in
// protectNames. keep must be >= 1.
func (m *Manager) PruneOld(ctx context.Context, namespace, pvcName string, keep int, protectNames ...string) ([]string, error) {
	if keep < 1 {
		return nil, errors.New("snapshot: keep must be >= 1")
	}
	selector := fmt.Sprintf("%s=%s,%s=%s", LabelPVC, formatLabelValue(pvcName), LabelPurpose, PurposePreUp)
	list, err := m.client.List(ctx, namespace, selector)
	if err != nil {
		return nil, err
	}

	protected := make(map[string]bool, len(protectNames))
	for _, n := range protectNames {
		if n != "" {
			protected[n] = true
		}
	}

	// Only consider snapshots with status.readyToUse == true so unready or failed
	// snapshots never displace known-good restore points.
	readyItems := make([]VolumeSnapshot, 0, len(list.Items))
	for _, s := range list.Items {
		if s.Status != nil && s.Status.ReadyToUse != nil && *s.Status.ReadyToUse {
			readyItems = append(readyItems, s)
		}
	}

	sort.Slice(readyItems, func(i, j int) bool {
		ti, _ := time.Parse(time.RFC3339, readyItems[i].Metadata.CreationTimestamp)
		tj, _ := time.Parse(time.RFC3339, readyItems[j].Metadata.CreationTimestamp)
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return readyItems[i].Metadata.Name > readyItems[j].Metadata.Name
	})

	if len(readyItems) <= keep {
		return nil, nil
	}
	var deleted []string
	for _, snap := range readyItems[keep:] {
		if protected[snap.Metadata.Name] {
			continue
		}
		if err := m.client.Delete(ctx, namespace, snap.Metadata.Name); err != nil {
			return deleted, fmt.Errorf("delete snapshot %s/%s: %w", namespace, snap.Metadata.Name, err)
		}
		deleted = append(deleted, snap.Metadata.Name)
	}
	return deleted, nil
}

// RollbackPVCOptions configures rendering of a standard Kubernetes PVC restore manifest.
type RollbackPVCOptions struct {
	Namespace        string
	TargetPVCName    string
	SnapshotName     string
	StorageClassName string
	AccessMode       string
	Size             string
	RestoreSize      string
}

// RollbackPVCOptionsFromSnapshot populates RollbackPVCOptions from a ready VolumeSnapshot,
// preserving its status.restoreSize so the restored PVC is never undersized.
func RollbackPVCOptionsFromSnapshot(snap *VolumeSnapshot, targetPVCName, storageClassName, accessMode string) RollbackPVCOptions {
	opts := RollbackPVCOptions{
		TargetPVCName:    targetPVCName,
		StorageClassName: storageClassName,
		AccessMode:       accessMode,
	}
	if snap != nil {
		opts.Namespace = snap.Metadata.Namespace
		opts.SnapshotName = snap.Metadata.Name
		if snap.Status != nil && snap.Status.RestoreSize != "" {
			opts.RestoreSize = snap.Status.RestoreSize
		}
	}
	return opts
}

// RenderRollbackPVCManifest returns a standard v1/PersistentVolumeClaim manifest
// serialized safely as JSON (valid Kubernetes YAML 1.2) that restores data from a
// snapshot.storage.k8s.io VolumeSnapshot.
func RenderRollbackPVCManifest(opts RollbackPVCOptions) (string, error) {
	if opts.Namespace == "" {
		return "", errors.New("snapshot: Namespace is required")
	}
	if opts.TargetPVCName == "" {
		return "", errors.New("snapshot: TargetPVCName is required")
	}
	if opts.SnapshotName == "" {
		return "", errors.New("snapshot: SnapshotName is required")
	}
	if opts.AccessMode == "" {
		opts.AccessMode = "ReadWriteMany"
	}
	storageSize := opts.Size
	if storageSize == "" {
		storageSize = opts.RestoreSize
	}
	if storageSize == "" {
		storageSize = "10Gi"
	}

	spec := map[string]any{
		"accessModes": []string{opts.AccessMode},
		"dataSource": map[string]any{
			"apiGroup": "snapshot.storage.k8s.io",
			"kind":     "VolumeSnapshot",
			"name":     opts.SnapshotName,
		},
		"resources": map[string]any{
			"requests": map[string]any{
				"storage": storageSize,
			},
		},
	}
	if opts.StorageClassName != "" {
		spec["storageClassName"] = opts.StorageClassName
	}

	manifest := map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      opts.TargetPVCName,
			"namespace": opts.Namespace,
			"labels": map[string]string{
				LabelManagedBy: "t3-ha",
			},
		},
		"spec": spec,
	}

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", fmt.Errorf("snapshot: marshal rollback manifest: %w", err)
	}
	return string(data) + "\n", nil
}

// formatPreUpgradeSnapshotName builds a <=63-char DNS-1123 VolumeSnapshot name
// that embeds a deterministic hash of pvcName and always preserves the full
// timestamp suffix so long PVC names never truncate the timestamp or collide.
func formatPreUpgradeSnapshotName(pvcName, ts string) string {
	sum := sha256.Sum256([]byte(pvcName))
	hashHex := hex.EncodeToString(sum[:4]) // 8 hex chars
	suffix := "-" + hashHex + "-pre-" + ts // 29 chars for YYYYMMDD-HHMMSS

	maxPrefix := 63 - len(suffix)
	prefix := sanitizeDNSLabel(pvcName)
	if len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		prefix = "pvc"
	}
	return prefix + suffix
}

func sanitizeDNSLabel(raw string) string {
	s := strings.ToLower(raw)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// formatLabelValue ensures a Kubernetes label value is valid (<= 63 chars,
// alphanumeric start/end, only [A-Za-z0-9._-]). Valid values <= 63 chars are
// returned unchanged; longer or invalid values are deterministically hash-truncated.
func formatLabelValue(raw string) string {
	if isValidK8sLabelValue(raw) {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	hashHex := hex.EncodeToString(sum[:4]) // 8 hex chars
	suffix := "-" + hashHex                // 9 chars
	maxPrefix := 63 - len(suffix)

	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	prefix := strings.TrimFunc(b.String(), isNotAlnum)
	if len(prefix) > maxPrefix {
		prefix = strings.TrimRightFunc(prefix[:maxPrefix], isNotAlnum)
	}
	if prefix == "" {
		prefix = "val"
	}
	return prefix + suffix
}

func isNotAlnum(r rune) bool {
	return !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'))
}

func isValidK8sLabelValue(v string) bool {
	if len(v) == 0 {
		return true
	}
	if len(v) > 63 {
		return false
	}
	if isNotAlnum(rune(v[0])) || isNotAlnum(rune(v[len(v)-1])) {
		return false
	}
	for _, r := range v {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}
