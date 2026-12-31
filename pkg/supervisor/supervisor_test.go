package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
)

type fakeLeaseClient struct {
	mu          sync.Mutex
	leases      map[string]*Lease
	nextRV      int
	failGet     error
	failUpdate  error
	updateCalls int
	onUpdate    func(l *Lease) error
}

func newFakeLeaseClient() *fakeLeaseClient {
	return &fakeLeaseClient{
		leases: make(map[string]*Lease),
		nextRV: 1,
	}
}

func leaseKey(ns, name string) string { return ns + "/" + name }

func (f *fakeLeaseClient) Get(_ context.Context, namespace, name string) (*Lease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGet != nil {
		return nil, f.failGet
	}
	l, ok := f.leases[leaseKey(namespace, name)]
	if !ok {
		return nil, k8sclient.ErrNotFound
	}
	cp := *l
	return &cp, nil
}

func (f *fakeLeaseClient) Create(_ context.Context, lease *Lease) (*Lease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := leaseKey(lease.Metadata.Namespace, lease.Metadata.Name)
	if _, exists := f.leases[key]; exists {
		return nil, k8sclient.ErrConflict
	}
	cp := *lease
	cp.Metadata.ResourceVersion = strconv.Itoa(f.nextRV)
	f.nextRV++
	f.leases[key] = &cp
	out := cp
	return &out, nil
}

func (f *fakeLeaseClient) Update(_ context.Context, lease *Lease) (*Lease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateCalls++
	if f.onUpdate != nil {
		if err := f.onUpdate(lease); err != nil {
			return nil, err
		}
	}
	if f.failUpdate != nil {
		return nil, f.failUpdate
	}
	key := leaseKey(lease.Metadata.Namespace, lease.Metadata.Name)
	existing, ok := f.leases[key]
	if !ok {
		return nil, k8sclient.ErrNotFound
	}
	if existing.Metadata.ResourceVersion != lease.Metadata.ResourceVersion {
		return nil, k8sclient.ErrConflict
	}
	cp := *lease
	cp.Metadata.ResourceVersion = strconv.Itoa(f.nextRV)
	f.nextRV++
	f.leases[key] = &cp
	out := cp
	return &out, nil
}

func (f *fakeLeaseClient) Delete(_ context.Context, namespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := leaseKey(namespace, name)
	if _, ok := f.leases[key]; !ok {
		return k8sclient.ErrNotFound
	}
	delete(f.leases, key)
	return nil
}

func waitForReady(t *testing.T, addr string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + addr + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for /readyz status %d on %s", want, addr)
}

func TestSupervisorGracefulSIGTERMDrain(t *testing.T) {
	fake := newFakeLeaseClient()
	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   5 * time.Second,
		RenewInterval:   50 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 2 * time.Second,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.1; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// Wait for probe server and readiness.
	deadline := time.Now().Add(2 * time.Second)
	for sup.ProbeAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 2*time.Second)

	// Trigger graceful drain.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on graceful drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for graceful drain")
	}

	if sup.Ready() {
		t.Error("expected Ready() == false after drain")
	}
	lease, err := fake.Get(context.Background(), "default", "t3-writer")
	if err != nil {
		t.Fatalf("Get lease after drain: %v", err)
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "" {
		t.Errorf("expected lease holderIdentity cleared, got %v", lease.Spec.HolderIdentity)
	}
}

func TestSupervisorFailClosedFencingOnLeaseLoss(t *testing.T) {
	fake := newFakeLeaseClient()
	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   5 * time.Second,
		RenewInterval:   40 * time.Millisecond,
		RetryPeriod:     40 * time.Millisecond,
		StopGracePeriod: 2 * time.Second,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap '' TERM; while true; do sleep 0.1; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for sup.ProbeAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 2*time.Second)

	// Simulate another node stealing the lease.
	fake.mu.Lock()
	l := fake.leases[leaseKey("default", "t3-writer")]
	l.Spec.HolderIdentity = stringPtr("pod-1")
	l.Metadata.ResourceVersion = "999"
	fake.mu.Unlock()

	select {
	case err := <-done:
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("expected ErrLeaseLost, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for fail-closed fence (SIGKILL after grace)")
	}

	if sup.Ready() {
		t.Error("expected Ready() == false after fencing")
	}
}

func TestSupervisorTakeOverExpiredLease(t *testing.T) {
	fake := newFakeLeaseClient()
	expired := formatMicroTime(time.Now().Add(-30 * time.Second))
	_, err := fake.Create(context.Background(), &Lease{
		Metadata: ObjectMeta{Name: "t3-writer", Namespace: "default"},
		Spec: LeaseSpec{
			HolderIdentity:       stringPtr("dead-pod"),
			LeaseDurationSeconds: int32Ptr(5),
			AcquireTime:          stringPtr(expired),
			RenewTime:            stringPtr(expired),
			LeaseTransitions:     int32Ptr(2),
		},
	})
	if err != nil {
		t.Fatalf("seed expired lease: %v", err)
	}

	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-new",
		LeaseDuration:   5 * time.Second,
		RenewInterval:   50 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 1 * time.Second,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.1; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for sup.ProbeAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 2*time.Second)

	l, err := fake.Get(context.Background(), "default", "t3-writer")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != "pod-new" {
		t.Errorf("holder = %v, want pod-new", l.Spec.HolderIdentity)
	}
	if l.Spec.LeaseTransitions == nil || *l.Spec.LeaseTransitions != 3 {
		t.Errorf("transitions = %v, want 3", l.Spec.LeaseTransitions)
	}

	cancel()
	<-done
}

func TestK8sLeaseClientWireProtocol(t *testing.T) {
	var seenMethod, seenPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			_ = json.NewEncoder(w).Encode(Lease{
				APIVersion: LeaseAPIVersion,
				Kind:       LeaseKind,
				Metadata:   ObjectMeta{Name: "my-lease", Namespace: "t3", ResourceVersion: "7"},
			})
		case http.MethodPost, http.MethodPut:
			var in Lease
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if in.APIVersion != LeaseAPIVersion || in.Kind != LeaseKind {
				http.Error(w, fmt.Sprintf("bad gvk: %s/%s", in.APIVersion, in.Kind), http.StatusBadRequest)
				return
			}
			in.Metadata.ResourceVersion = "8"
			_ = json.NewEncoder(w).Encode(in)
		case http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	hc, err := k8sclient.New(k8sclient.Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("k8sclient.New: %v", err)
	}
	lc := NewK8sLeaseClient(hc)

	got, err := lc.Get(context.Background(), "t3", "my-lease")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if seenMethod != http.MethodGet || seenPath != "/apis/coordination.k8s.io/v1/namespaces/t3/leases/my-lease" {
		t.Errorf("Get = %s %s", seenMethod, seenPath)
	}
	if got.Metadata.ResourceVersion != "7" {
		t.Errorf("RV = %q, want 7", got.Metadata.ResourceVersion)
	}

	updated, err := lc.Update(context.Background(), got)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if seenMethod != http.MethodPut || updated.Metadata.ResourceVersion != "8" {
		t.Errorf("Update = %s rv=%s", seenMethod, updated.Metadata.ResourceVersion)
	}

	if err := lc.Delete(context.Background(), "t3", "my-lease"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if seenMethod != http.MethodDelete {
		t.Errorf("Delete method = %s", seenMethod)
	}
}
