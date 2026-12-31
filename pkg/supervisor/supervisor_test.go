package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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

// cutLeaseClient simulates an API server partition where Get/Update hang until ctx expires.
type cutLeaseClient struct {
	LeaseClient
	cut atomic.Bool
}

func (c *cutLeaseClient) Get(ctx context.Context, ns, name string) (*Lease, error) {
	if c.cut.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.LeaseClient.Get(ctx, ns, name)
}

func (c *cutLeaseClient) Update(ctx context.Context, lease *Lease) (*Lease, error) {
	if c.cut.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.LeaseClient.Update(ctx, lease)
}

func waitForEndpoint(t *testing.T, addr, path string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + addr + path)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s status %d on %s", path, want, addr)
}

func waitForReady(t *testing.T, addr string, want int, timeout time.Duration) {
	t.Helper()
	waitForEndpoint(t, addr, "/leaderz", want, timeout)
}

func pidAliveFromFile(path string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}

func waitUntil(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func TestConfigValidateRejectsUnsafeFencingTimings(t *testing.T) {
	tests := []struct {
		name  string
		lease time.Duration
		dead  time.Duration
		renew time.Duration
		grace time.Duration
	}{
		{"deadline+grace equals lease", 15 * time.Second, 10 * time.Second, 2 * time.Second, 5 * time.Second},
		{"deadline+grace exceeds lease", 15 * time.Second, 10 * time.Second, 2 * time.Second, 6 * time.Second},
		{"renew equals deadline", 15 * time.Second, 8 * time.Second, 8 * time.Second, 5 * time.Second},
		{"renew exceeds deadline", 15 * time.Second, 5 * time.Second, 6 * time.Second, 5 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				Namespace:       "default",
				LeaseName:       "l",
				HolderIdentity:  "pod-0",
				LeaseDuration:   tc.lease,
				RenewDeadline:   tc.dead,
				RenewInterval:   tc.renew,
				StopGracePeriod: tc.grace,
				Command:         []string{"true"},
			}
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected Validate() error for %s, got nil", tc.name)
			}
		})
	}
}

func TestSupervisorGracefulSIGTERMDrain(t *testing.T) {
	fake := newFakeLeaseClient()
	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   5 * time.Second,
		RenewDeadline:   2 * time.Second,
		RenewInterval:   50 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 1 * time.Second,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	waitUntil(2*time.Second, func() bool { return sup.ProbeAddr() != "" })
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 2*time.Second)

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
		RenewDeadline:   2 * time.Second,
		RenewInterval:   40 * time.Millisecond,
		RetryPeriod:     40 * time.Millisecond,
		StopGracePeriod: 500 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap '' TERM; while true; do sleep 0.05; done"},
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

	waitUntil(2*time.Second, func() bool { return sup.ProbeAddr() != "" })
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 2*time.Second)

	// Simulate another node stealing the lease.
	fake.mu.Lock()
	l := fake.leases[leaseKey("default", "t3-writer")]
	l.Spec.HolderIdentity = stringPtr("pod-1-other")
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

func TestSupervisorAPIPartitionFencesStrictlyBeforeExpiry(t *testing.T) {
	fake := newFakeLeaseClient()
	cutA := &cutLeaseClient{LeaseClient: fake}
	dir := t.TempDir()
	pidA, pidB := filepath.Join(dir, "a.pid"), filepath.Join(dir, "b.pid")
	stubborn := "trap '' TERM; while true; do sleep 0.02; done"

	supA, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   2 * time.Second,
		RenewDeadline:   700 * time.Millisecond,
		RenewInterval:   150 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 500 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "echo $$ >" + pidA + "; " + stubborn},
	}, cutA)
	if err != nil {
		t.Fatalf("New A: %v", err)
	}
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	doneA := make(chan error, 1)
	go func() { doneA <- supA.Run(ctxA) }()

	if !waitUntil(2*time.Second, func() bool { return supA.LeaderReady() && pidAliveFromFile(pidA) }) {
		t.Fatal("supervisor A did not become ready")
	}

	// Partition A from the API server and start standby B.
	cutA.cut.Store(true)
	supB, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-1",
		LeaseDuration:   2 * time.Second,
		RenewDeadline:   700 * time.Millisecond,
		RenewInterval:   150 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 200 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "echo $$ >" + pidB + "; " + stubborn},
	}, fake)
	if err != nil {
		t.Fatalf("New B: %v", err)
	}
	ctxB, cancelB := context.WithCancel(context.Background())
	doneB := make(chan error, 1)
	go func() { doneB <- supB.Run(ctxB) }()
	defer func() {
		cancelB()
		<-doneB
	}()

	var overlap bool
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if pidAliveFromFile(pidA) && pidAliveFromFile(pidB) {
			overlap = true
			break
		}
		if supB.LeaderReady() && !pidAliveFromFile(pidA) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if overlap {
		t.Fatal("split-brain detected: both writer A and writer B were alive concurrently")
	}
	if !supB.LeaderReady() {
		t.Fatal("expected standby B to acquire lease after A fenced and lease expired")
	}

	errA := <-doneA
	if !errors.Is(errA, ErrLeaseLost) {
		t.Fatalf("expected A to exit with ErrLeaseLost, got %v", errA)
	}
}

func TestSupervisorUniqueHolderIdentityPreventsReusedPodSplitBrain(t *testing.T) {
	fake := newFakeLeaseClient()
	mk := func() (*Supervisor, context.CancelFunc, chan error) {
		s, err := New(Config{
			Namespace:       "default",
			LeaseName:       "t3-writer",
			HolderIdentity:  "pod-0", // Same base pod name intentionally!
			LeaseDuration:   2 * time.Second,
			RenewDeadline:   800 * time.Millisecond,
			RenewInterval:   150 * time.Millisecond,
			RetryPeriod:     50 * time.Millisecond,
			StopGracePeriod: 200 * time.Millisecond,
			ProbeAddr:       "127.0.0.1:0",
			Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
		}, fake)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		return s, cancel, done
	}

	a, ca, da := mk()
	defer func() { ca(); <-da }()
	if !waitUntil(2*time.Second, a.LeaderReady) {
		t.Fatal("supervisor A did not acquire lease")
	}

	b, cb, db := mk()
	defer func() { cb(); <-db }()

	if a.HolderIdentity() == b.HolderIdentity() {
		t.Fatalf("expected unique holder identities, both got %q", a.HolderIdentity())
	}

	time.Sleep(500 * time.Millisecond)
	if !a.LeaderReady() {
		t.Fatal("expected A to remain leader")
	}
	if b.LeaderReady() {
		t.Fatal("expected B with same base pod name NOT to steal leadership")
	}
}

func TestSupervisorClockSkewDoesNotStealLiveLease(t *testing.T) {
	fake := newFakeLeaseClient()
	supA, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   2 * time.Second,
		RenewDeadline:   800 * time.Millisecond,
		RenewInterval:   150 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 200 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New A: %v", err)
	}
	ctxA, cancelA := context.WithCancel(context.Background())
	doneA := make(chan error, 1)
	go func() { doneA <- supA.Run(ctxA) }()
	defer func() { cancelA(); <-doneA }()

	if !waitUntil(2*time.Second, supA.LeaderReady) {
		t.Fatal("supervisor A did not become ready")
	}

	// Standby B has a +10s wall-clock skew relative to A.
	supB, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-1",
		LeaseDuration:   2 * time.Second,
		RenewDeadline:   800 * time.Millisecond,
		RenewInterval:   150 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 200 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
		Now:             func() time.Time { return time.Now().Add(10 * time.Second) },
	}, fake)
	if err != nil {
		t.Fatalf("New B: %v", err)
	}
	ctxB, cancelB := context.WithCancel(context.Background())
	doneB := make(chan error, 1)
	go func() { doneB <- supB.Run(ctxB) }()
	defer func() { cancelB(); <-doneB }()

	if waitUntil(600*time.Millisecond, func() bool { return supA.LeaderReady() && supB.LeaderReady() }) {
		t.Fatal("clock-skewed standby B stole a live lease from A")
	}

	// Also verify missing or malformed renewTime fails closed.
	now := time.Now()
	if supB.isLeaseExpiredLocally(&Lease{Spec: LeaseSpec{HolderIdentity: stringPtr("other")}}, now) {
		t.Fatal("expected missing renewTime to fail closed")
	}
	if supB.isLeaseExpiredLocally(&Lease{Spec: LeaseSpec{HolderIdentity: stringPtr("other"), RenewTime: stringPtr("not-a-time")}}, now) {
		t.Fatal("expected malformed renewTime to fail closed")
	}
}

func TestSupervisorKillsGrandchildProcessGroupBeforeLeaseRelease(t *testing.T) {
	fake := newFakeLeaseClient()
	grandPIDFile := filepath.Join(t.TempDir(), "grand.pid")

	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   5 * time.Second,
		RenewDeadline:   2 * time.Second,
		RenewInterval:   200 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 1 * time.Second,
		ProbeAddr:       "127.0.0.1:0",
		Command: []string{
			"sh", "-c",
			"(trap '' TERM; exec sleep 30) & echo $! >" + grandPIDFile + "; trap 'exit 0' TERM; while true; do sleep 0.05; done",
		},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	if !waitUntil(2*time.Second, func() bool { return sup.LeaderReady() && pidAliveFromFile(grandPIDFile) }) {
		t.Fatal("child and grandchild did not start")
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error on clean drain: %v", err)
	}

	if pidAliveFromFile(grandPIDFile) {
		b, _ := os.ReadFile(grandPIDFile)
		if pid, _ := strconv.Atoi(strings.TrimSpace(string(b))); pid > 1 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		t.Fatal("grandchild process survived after supervisor exited and released Lease")
	}
	l, err := fake.Get(context.Background(), "default", "t3-writer")
	if err != nil {
		t.Fatalf("Get lease: %v", err)
	}
	if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != "" {
		t.Fatalf("expected lease released cleanly, got %v", l.Spec.HolderIdentity)
	}
}

func TestSupervisorTransientRenewRetryAndSigtermDuringRenew(t *testing.T) {
	t.Run("transient 500 error retried within deadline", func(t *testing.T) {
		fake := newFakeLeaseClient()
		var failOnce atomic.Int32
		failOnce.Store(2)
		fake.onUpdate = func(_ *Lease) error {
			if failOnce.Add(-1) >= 0 {
				return &k8sclient.StatusError{Code: http.StatusInternalServerError, Message: "transient"}
			}
			return nil
		}

		sup, err := New(Config{
			Namespace:       "default",
			LeaseName:       "t3-writer",
			HolderIdentity:  "pod-0",
			LeaseDuration:   4 * time.Second,
			RenewDeadline:   2 * time.Second,
			RenewInterval:   100 * time.Millisecond,
			RetryPeriod:     40 * time.Millisecond,
			StopGracePeriod: 500 * time.Millisecond,
			ProbeAddr:       "127.0.0.1:0",
			Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
		}, fake)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- sup.Run(ctx) }()

		if !waitUntil(2*time.Second, sup.Ready) {
			t.Fatal("supervisor did not become ready")
		}
		time.Sleep(400 * time.Millisecond)
		if !sup.Ready() {
			t.Fatal("expected supervisor to survive transient 500 errors without fencing")
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run error on clean drain: %v", err)
		}
	})

	t.Run("SIGTERM during blocked renew drains cleanly", func(t *testing.T) {
		fake := newFakeLeaseClient()
		cut := &cutLeaseClient{LeaseClient: fake}

		sup, err := New(Config{
			Namespace:       "default",
			LeaseName:       "t3-writer",
			HolderIdentity:  "pod-0",
			LeaseDuration:   4 * time.Second,
			RenewDeadline:   2 * time.Second,
			RenewInterval:   150 * time.Millisecond,
			RetryPeriod:     50 * time.Millisecond,
			StopGracePeriod: 500 * time.Millisecond,
			ProbeAddr:       "127.0.0.1:0",
			Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
		}, cut)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- sup.Run(ctx) }()

		if !waitUntil(2*time.Second, sup.Ready) {
			t.Fatal("supervisor did not become ready")
		}
		cut.cut.Store(true)
		time.Sleep(250 * time.Millisecond)
		cancel()
		cut.cut.Store(false)

		err = <-done
		if err != nil {
			t.Fatalf("expected clean nil exit on SIGTERM mid-renew, got %v", err)
		}
		l, _ := fake.Get(context.Background(), "default", "t3-writer")
		if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != "" {
			t.Fatalf("expected lease released on SIGTERM mid-renew, got %v", l.Spec.HolderIdentity)
		}
	})
}

func TestSupervisorAppReadinessAndLogForwarding(t *testing.T) {
	var appReady atomic.Bool
	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if appReady.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer appSrv.Close()

	var outBuf bytes.Buffer
	fake := newFakeLeaseClient()
	sup, err := New(Config{
		Namespace:            "default",
		LeaseName:            "t3-writer",
		HolderIdentity:       "pod-0",
		LeaseDuration:        5 * time.Second,
		RenewDeadline:        2 * time.Second,
		RenewInterval:        200 * time.Millisecond,
		RetryPeriod:          50 * time.Millisecond,
		StopGracePeriod:      500 * time.Millisecond,
		ProbeAddr:            "127.0.0.1:0",
		AppReadyURL:          appSrv.URL,
		AppReadyPollInterval: 30 * time.Millisecond,
		Stdout:               &outBuf,
		Command:              []string{"sh", "-c", "echo child-started; trap 'exit 0' TERM; while true; do sleep 0.05; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	if !waitUntil(2*time.Second, func() bool { return sup.State() == StateLeading }) {
		t.Fatal("supervisor did not reach StateLeading")
	}
	if sup.Ready() {
		t.Fatal("expected supervisor /readyz to stay false while AppReadyURL returns 503")
	}

	appReady.Store(true)
	if !waitUntil(2*time.Second, sup.Ready) {
		t.Fatal("expected supervisor /readyz to flip true once AppReadyURL returns 200")
	}

	cancel()
	<-done

	if !strings.Contains(outBuf.String(), "child-started") {
		t.Fatalf("expected child stdout forwarded, got %q", outBuf.String())
	}
}

func TestSupervisorTakeOverExpiredLease(t *testing.T) {
	fake := newFakeLeaseClient()
	expired := formatMicroTime(time.Now().Add(-30 * time.Second))
	_, err := fake.Create(context.Background(), &Lease{
		Metadata: ObjectMeta{Name: "t3-writer", Namespace: "default"},
		Spec: LeaseSpec{
			HolderIdentity:       stringPtr("dead-pod-1234"),
			LeaseDurationSeconds: int32Ptr(1),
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
		LeaseDuration:   2 * time.Second,
		RenewDeadline:   800 * time.Millisecond,
		RenewInterval:   100 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 300 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	waitUntil(2*time.Second, func() bool { return sup.ProbeAddr() != "" })
	waitForReady(t, sup.ProbeAddr(), http.StatusOK, 3*time.Second)

	l, err := fake.Get(context.Background(), "default", "t3-writer")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != sup.HolderIdentity() {
		t.Errorf("holder = %v, want %q", l.Spec.HolderIdentity, sup.HolderIdentity())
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

type slowGetLeaseClient struct {
	LeaseClient
	onGet func() *Lease
}

func (s *slowGetLeaseClient) Get(context.Context, string, string) (*Lease, error) {
	return s.onGet(), nil
}
func (s *slowGetLeaseClient) Update(_ context.Context, l *Lease) (*Lease, error) {
	return l, nil
}

// Regression test from probe 1: a slow Get returning after the holder renewed must
// never backdate obsAt to before Get returned (which caused a split-brain window).
func TestSupervisorObsAtReadAfterSlowGet(t *testing.T) {
	base := time.Now()
	clk := base
	first := true
	h := "other"
	rt := formatMicroTime(base.Add(9900 * time.Millisecond))
	c := &slowGetLeaseClient{onGet: func() *Lease {
		if first {
			first = false
			clk = base.Add(10 * time.Second)
		}
		return &Lease{Spec: LeaseSpec{
			HolderIdentity:       &h,
			RenewTime:            &rt,
			LeaseDurationSeconds: int32Ptr(15),
			LeaseTransitions:     int32Ptr(0),
		}}
	}}
	s, err := New(Config{
		Namespace:       "n",
		LeaseName:       "l",
		HolderIdentity:  "me",
		Command:         []string{"true"},
		LeaseDuration:   15 * time.Second,
		RenewDeadline:   8 * time.Second,
		StopGracePeriod: 5 * time.Second,
		RenewInterval:   2 * time.Second,
		Now:             func() time.Time { return clk },
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, c)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		ok, _ := s.tryAcquire(context.Background())
		if ok {
			at := clk.Sub(base)
			if at < 22900*time.Millisecond {
				t.Fatalf("split-brain window: standby acquired at T0+%v; holder renewed T0+9.9s (live until T0+22.9s)", at)
			}
			return
		}
		clk = clk.Add(2 * time.Second)
	}
	t.Fatal("standby never acquired lease after full expiry")
}

// Regression test for LeaseDuration integer-second truncation in Validate().
func TestSupervisorDurationTruncationRejected(t *testing.T) {
	c := Config{
		Namespace:       "n",
		LeaseName:       "l",
		HolderIdentity:  "me",
		Command:         []string{"true"},
		LeaseDuration:   15900 * time.Millisecond,
		RenewDeadline:   10 * time.Second,
		StopGracePeriod: 5500 * time.Millisecond,
		RenewInterval:   2 * time.Second,
	}
	if err := c.Validate(); err == nil {
		t.Fatalf("unsafe config accepted: RenewDeadline+StopGracePeriod=%v > published %ds",
			c.RenewDeadline+c.StopGracePeriod, leaseDurationSeconds(c.LeaseDuration))
	}

	subSec := Config{
		Namespace:       "n",
		LeaseName:       "l",
		HolderIdentity:  "me",
		Command:         []string{"true"},
		LeaseDuration:   500 * time.Millisecond,
		RenewDeadline:   200 * time.Millisecond,
		StopGracePeriod: 100 * time.Millisecond,
		RenewInterval:   50 * time.Millisecond,
	}
	if err := subSec.Validate(); err == nil {
		t.Fatal("expected sub-second LeaseDuration to be rejected")
	}
}

// Regression test for finding 3: healthy standby reports /readyz 200 (unblocking
// StatefulSet rolling updates) and /leaderz 503; leader reports both 200.
func TestSupervisorStandbyReadyzVsLeaderz(t *testing.T) {
	fake := newFakeLeaseClient()
	mk := func(id string) (*Supervisor, context.CancelFunc, chan error) {
		s, err := New(Config{
			Namespace:       "default",
			LeaseName:       "t3-writer",
			HolderIdentity:  id,
			LeaseDuration:   4 * time.Second,
			RenewDeadline:   1500 * time.Millisecond,
			RenewInterval:   150 * time.Millisecond,
			RetryPeriod:     50 * time.Millisecond,
			StopGracePeriod: 400 * time.Millisecond,
			ProbeAddr:       "127.0.0.1:0",
			Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
		}, fake)
		if err != nil {
			t.Fatalf("New(%s): %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		return s, cancel, done
	}

	leader, cancelL, doneL := mk("pod-0")
	defer func() { cancelL(); <-doneL }()
	waitUntil(2*time.Second, func() bool { return leader.ProbeAddr() != "" })
	waitForEndpoint(t, leader.ProbeAddr(), "/leaderz", http.StatusOK, 2*time.Second)
	waitForEndpoint(t, leader.ProbeAddr(), "/readyz", http.StatusOK, 2*time.Second)

	standby, cancelS, doneS := mk("pod-1")
	defer func() { cancelS(); <-doneS }()
	waitUntil(2*time.Second, func() bool { return standby.ProbeAddr() != "" })
	waitForEndpoint(t, standby.ProbeAddr(), "/readyz", http.StatusOK, 2*time.Second)
	waitForEndpoint(t, standby.ProbeAddr(), "/leaderz", http.StatusServiceUnavailable, 2*time.Second)
}

// Regression test for finding 2: callers MUST NOT release the Lease if
// killProcessGroup cannot confirm ESRCH (process group empty).
func TestSupervisorDoesNotReleaseLeaseIfProcessGroupNotEmpty(t *testing.T) {
	fake := newFakeLeaseClient()
	sup, err := New(Config{
		Namespace:       "default",
		LeaseName:       "t3-writer",
		HolderIdentity:  "pod-0",
		LeaseDuration:   5 * time.Second,
		RenewDeadline:   2 * time.Second,
		RenewInterval:   100 * time.Millisecond,
		RetryPeriod:     50 * time.Millisecond,
		StopGracePeriod: 500 * time.Millisecond,
		ProbeAddr:       "127.0.0.1:0",
		Command:         []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 0.05; done"},
	}, fake)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sup.killPGFn = func(int) bool { return false }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()

	if !waitUntil(2*time.Second, sup.LeaderReady) {
		t.Fatal("supervisor did not become leader")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run error: %v", err)
	}

	lease, err := fake.Get(context.Background(), "default", "t3-writer")
	if err != nil {
		t.Fatalf("Get lease: %v", err)
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != sup.HolderIdentity() {
		t.Fatalf("lease was released despite unconfirmed process group termination: holder=%v, want %q",
			lease.Spec.HolderIdentity, sup.HolderIdentity())
	}
}

// Regression test from probe 2: under PR_SET_CHILD_SUBREAPER (mirroring PID 1 in a pod),
// orphaned grandchildren in the child's process group are killed, reaped, confirmed ESRCH,
// and only then is the Lease released.
func TestSupervisorSubreaperReapsOrphansBeforeRelease(t *testing.T) {
	if os.Getenv("T3_HA_SUBREAPER_HELPER") == "1" {
		const prSetChildSubreaper = 36
		_, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0)
		if errno != 0 {
			t.Fatalf("PR_SET_CHILD_SUBREAPER failed: %v", errno)
		}
		fake := newFakeLeaseClient()
		sup, err := New(Config{
			Namespace:       "default",
			LeaseName:       "t3-writer",
			HolderIdentity:  "pod-0",
			LeaseDuration:   5 * time.Second,
			RenewDeadline:   2 * time.Second,
			RenewInterval:   100 * time.Millisecond,
			RetryPeriod:     50 * time.Millisecond,
			StopGracePeriod: 300 * time.Millisecond,
			ProbeAddr:       "127.0.0.1:0",
			Command:         []string{"/bin/sh", "-c", "sleep 100 & sleep 100 & wait"},
		}, fake)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- sup.Run(ctx) }()
		if !waitUntil(2*time.Second, sup.LeaderReady) {
			t.Fatal("supervisor did not become leader")
		}
		time.Sleep(150 * time.Millisecond)
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run error: %v", err)
		}
		lease, err := fake.Get(context.Background(), "default", "t3-writer")
		if err != nil {
			t.Fatalf("Get lease: %v", err)
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "" {
			t.Fatalf("expected lease released cleanly after reaping orphans, got holder=%v", lease.Spec.HolderIdentity)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestSupervisorSubreaperReapsOrphansBeforeRelease$")
	cmd.Env = append(os.Environ(), "T3_HA_SUBREAPER_HELPER=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("subreaper subprocess failed: %v\n%s", err, string(out))
	}
}
