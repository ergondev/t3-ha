package snapshot

import (
	"context"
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
		name = sanitizeName(opts.PVCName + "-pre-upgrade-" + ts)
	}
	labels := map[string]string{
		LabelManagedBy: "t3-ha",
		LabelPVC:       opts.PVCName,
		LabelPurpose:   PurposePreUp,
	}
	for k, v := range opts.ExtraLabels {
		labels[k] = v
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

// PruneOld keeps the newest keep pre-upgrade VolumeSnapshots for pvcName and
// deletes any older ones, returning the deleted snapshot names.
func (m *Manager) PruneOld(ctx context.Context, namespace, pvcName string, keep int) ([]string, error) {
	if keep < 0 {
		return nil, errors.New("snapshot: keep must be >= 0")
	}
	selector := fmt.Sprintf("%s=%s,%s=%s", LabelPVC, pvcName, LabelPurpose, PurposePreUp)
	list, err := m.client.List(ctx, namespace, selector)
	if err != nil {
		return nil, err
	}
	items := make([]VolumeSnapshot, len(list.Items))
	copy(items, list.Items)
	sort.Slice(items, func(i, j int) bool {
		ti, _ := time.Parse(time.RFC3339, items[i].Metadata.CreationTimestamp)
		tj, _ := time.Parse(time.RFC3339, items[j].Metadata.CreationTimestamp)
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return items[i].Metadata.Name > items[j].Metadata.Name
	})

	if len(items) <= keep {
		return nil, nil
	}
	var deleted []string
	for _, snap := range items[keep:] {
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
}

// RenderRollbackPVCManifest returns a standard v1/PersistentVolumeClaim YAML
// manifest that restores data from a snapshot.storage.k8s.io VolumeSnapshot.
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
		opts.AccessMode = "ReadWriteOnce"
	}
	if opts.Size == "" {
		opts.Size = "10Gi"
	}

	var b strings.Builder
	b.WriteString("apiVersion: v1\n")
	b.WriteString("kind: PersistentVolumeClaim\n")
	b.WriteString("metadata:\n")
	fmt.Fprintf(&b, "  name: %s\n", opts.TargetPVCName)
	fmt.Fprintf(&b, "  namespace: %s\n", opts.Namespace)
	b.WriteString("  labels:\n")
	b.WriteString("    app.kubernetes.io/managed-by: t3-ha\n")
	b.WriteString("spec:\n")
	b.WriteString("  accessModes:\n")
	fmt.Fprintf(&b, "    - %s\n", opts.AccessMode)
	if opts.StorageClassName != "" {
		fmt.Fprintf(&b, "  storageClassName: %s\n", opts.StorageClassName)
	}
	b.WriteString("  dataSource:\n")
	b.WriteString("    apiGroup: snapshot.storage.k8s.io\n")
	b.WriteString("    kind: VolumeSnapshot\n")
	fmt.Fprintf(&b, "    name: %s\n", opts.SnapshotName)
	b.WriteString("  resources:\n")
	b.WriteString("    requests:\n")
	fmt.Fprintf(&b, "      storage: %s\n", opts.Size)
	return b.String(), nil
}

func sanitizeName(raw string) string {
	s := strings.ToLower(raw)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 63 {
		out = strings.TrimRight(out[:63], "-")
	}
	return out
}
