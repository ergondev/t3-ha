package supervisor

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
)

const (
	// LeaseAPIVersion is the standard Kubernetes Lease API version.
	LeaseAPIVersion = "coordination.k8s.io/v1"
	// LeaseKind is the standard Kubernetes Lease resource kind.
	LeaseKind = "Lease"
	// MicroTimeFormat matches Kubernetes metav1.MicroTime JSON encoding.
	MicroTimeFormat = "2006-01-02T15:04:05.000000Z07:00"
)

// ObjectMeta contains the subset of Kubernetes ObjectMeta used for Leases.
type ObjectMeta struct {
	Name            string            `json:"name,omitempty"`
	Namespace       string            `json:"namespace,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
}

// LeaseSpec mirrors coordination.k8s.io/v1 LeaseSpec.
type LeaseSpec struct {
	HolderIdentity       *string `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds *int32  `json:"leaseDurationSeconds,omitempty"`
	AcquireTime          *string `json:"acquireTime,omitempty"`
	RenewTime            *string `json:"renewTime,omitempty"`
	LeaseTransitions     *int32  `json:"leaseTransitions,omitempty"`
}

// Lease mirrors coordination.k8s.io/v1 Lease.
type Lease struct {
	APIVersion string     `json:"apiVersion,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Metadata   ObjectMeta `json:"metadata"`
	Spec       LeaseSpec  `json:"spec"`
}

// LeaseClient abstracts CRUD operations on a coordination.k8s.io/v1 Lease.
type LeaseClient interface {
	Get(ctx context.Context, namespace, name string) (*Lease, error)
	Create(ctx context.Context, lease *Lease) (*Lease, error)
	Update(ctx context.Context, lease *Lease) (*Lease, error)
	Delete(ctx context.Context, namespace, name string) error
}

// K8sLeaseClient implements LeaseClient using a Kubernetes REST API client.
type K8sLeaseClient struct {
	client *k8sclient.Client
}

// NewK8sLeaseClient returns a K8sLeaseClient backed by client.
func NewK8sLeaseClient(client *k8sclient.Client) *K8sLeaseClient {
	return &K8sLeaseClient{client: client}
}

func leaseCollectionPath(namespace string) string {
	return fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases", url.PathEscape(namespace))
}

func leaseItemPath(namespace, name string) string {
	return fmt.Sprintf("%s/%s", leaseCollectionPath(namespace), url.PathEscape(name))
}

// Get fetches a Lease by namespace and name.
func (c *K8sLeaseClient) Get(ctx context.Context, namespace, name string) (*Lease, error) {
	var out Lease
	if err := c.client.DoJSON(ctx, http.MethodGet, leaseItemPath(namespace, name), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Create creates a new Lease.
func (c *K8sLeaseClient) Create(ctx context.Context, lease *Lease) (*Lease, error) {
	req := *lease
	req.APIVersion = LeaseAPIVersion
	req.Kind = LeaseKind
	var out Lease
	if err := c.client.DoJSON(ctx, http.MethodPost, leaseCollectionPath(lease.Metadata.Namespace), &req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Update replaces an existing Lease using optimistic concurrency via resourceVersion.
func (c *K8sLeaseClient) Update(ctx context.Context, lease *Lease) (*Lease, error) {
	req := *lease
	req.APIVersion = LeaseAPIVersion
	req.Kind = LeaseKind
	var out Lease
	if err := c.client.DoJSON(ctx, http.MethodPut, leaseItemPath(lease.Metadata.Namespace, lease.Metadata.Name), &req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes a Lease by namespace and name.
func (c *K8sLeaseClient) Delete(ctx context.Context, namespace, name string) error {
	return c.client.DoJSON(ctx, http.MethodDelete, leaseItemPath(namespace, name), nil, nil)
}

func formatMicroTime(t time.Time) string {
	return t.UTC().Format(MicroTimeFormat)
}

func parseMicroTime(s string) (time.Time, error) {
	if t, err := time.Parse(MicroTimeFormat, s); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339Nano, s)
}

func stringPtr(s string) *string { return &s }
func int32Ptr(v int32) *int32    { return &v }
