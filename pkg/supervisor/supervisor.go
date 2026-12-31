package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
)

// State represents the lifecycle state of the Supervisor.
type State string

const (
	StateStarting  State = "starting"
	StateAcquiring State = "acquiring"
	StateLeading   State = "leading"
	StateDraining  State = "draining"
	StateStopped   State = "stopped"
)

// ErrLeaseLost is returned when the supervisor loses leadership and fences its child.
var ErrLeaseLost = errors.New("supervisor: lease lost, child fenced")

// Config configures a Supervisor instance.
type Config struct {
	Namespace       string
	LeaseName       string
	HolderIdentity  string
	LeaseDuration   time.Duration
	RenewInterval   time.Duration
	RetryPeriod     time.Duration
	StopGracePeriod time.Duration
	ProbeAddr       string
	Command         []string
	Logger          *slog.Logger
	Now             func() time.Time
}

// Validate applies defaults and checks required fields.
func (c *Config) Validate() error {
	if c.Namespace == "" {
		return errors.New("supervisor: Namespace is required")
	}
	if c.LeaseName == "" {
		return errors.New("supervisor: LeaseName is required")
	}
	if c.HolderIdentity == "" {
		return errors.New("supervisor: HolderIdentity is required")
	}
	if len(c.Command) == 0 {
		return errors.New("supervisor: Command is required")
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 15 * time.Second
	}
	if c.RenewInterval <= 0 {
		c.RenewInterval = c.LeaseDuration / 3
		if c.RenewInterval < 10*time.Millisecond {
			c.RenewInterval = 10 * time.Millisecond
		}
	}
	if c.RetryPeriod <= 0 {
		c.RetryPeriod = 2 * time.Second
	}
	if c.StopGracePeriod <= 0 {
		c.StopGracePeriod = 10 * time.Second
	}
	if c.ProbeAddr == "" {
		c.ProbeAddr = ":8081"
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return nil
}

// Supervisor guards a single-writer child process behind a Kubernetes Lease.
type Supervisor struct {
	cfg   Config
	lease LeaseClient

	ready atomic.Bool

	mu       sync.RWMutex
	state    State
	observed *Lease
	probeURL string
}

// New creates a Supervisor. Call Run to start probes, acquire the Lease, and supervise the child.
func New(cfg Config, leaseClient LeaseClient) (*Supervisor, error) {
	if leaseClient == nil {
		return nil, errors.New("supervisor: LeaseClient is required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Supervisor{
		cfg:   cfg,
		lease: leaseClient,
		state: StateStarting,
	}, nil
}

// Ready reports whether the supervisor currently holds the Lease and serves traffic.
func (s *Supervisor) Ready() bool {
	return s.ready.Load()
}

// State returns the current supervisor lifecycle state.
func (s *Supervisor) State() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// ProbeAddr returns the bound HTTP probe address (useful when ProbeAddr is ":0").
func (s *Supervisor) ProbeAddr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.probeURL
}

func (s *Supervisor) setState(st State) {
	s.mu.Lock()
	s.state = st
	s.mu.Unlock()
}

func (s *Supervisor) setObservedLease(l *Lease) {
	s.mu.Lock()
	if l != nil {
		copyLease := *l
		s.observed = &copyLease
	} else {
		s.observed = nil
	}
	s.mu.Unlock()
}

func (s *Supervisor) getObservedLease() *Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.observed == nil {
		return nil
	}
	copyLease := *s.observed
	return &copyLease
}

// Handler returns the HTTP probe handler exposing /healthz and /readyz.
func (s *Supervisor) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"state":  s.State(),
		})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if s.Ready() {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "ready",
				"state":  s.State(),
				"holder": s.cfg.HolderIdentity,
			})
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "not_ready",
			"state":  s.State(),
		})
	})
	return mux
}

// Run executes the probe server, lease acquisition loop, child supervision,
// fail-closed fencing on lease loss, and graceful SIGTERM drain on ctx cancel.
func (s *Supervisor) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.ProbeAddr)
	if err != nil {
		return fmt.Errorf("supervisor: listen probe addr %s: %w", s.cfg.ProbeAddr, err)
	}
	s.mu.Lock()
	s.probeURL = ln.Addr().String()
	s.mu.Unlock()

	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.cfg.Logger.Error("probe server error", "err", err)
		}
	}()
	defer func() {
		s.ready.Store(false)
		s.setState(StateStopped)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	s.setState(StateAcquiring)
	if err := s.acquireLoop(ctx); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return err
	}

	// Start the managed child process only after acquiring the Lease.
	cmd := exec.Command(s.cfg.Command[0], s.cfg.Command[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		s.releaseLease()
		return fmt.Errorf("supervisor: start child: %w", err)
	}
	s.cfg.Logger.Info("started managed child", "pid", cmd.Process.Pid, "holder", s.cfg.HolderIdentity)

	childDone := make(chan error, 1)
	go func() {
		childDone <- cmd.Wait()
	}()

	s.setState(StateLeading)
	s.ready.Store(true)

	ticker := time.NewTicker(s.cfg.RenewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Zero-downtime SIGTERM drain: flip /readyz immediately, wait for child
			// graceful shutdown, then release the Lease cleanly.
			s.cfg.Logger.Info("draining supervisor on shutdown signal")
			s.ready.Store(false)
			s.setState(StateDraining)
			s.terminateChild(cmd, childDone)
			s.releaseLease()
			return nil

		case err := <-childDone:
			s.ready.Store(false)
			s.setState(StateDraining)
			s.releaseLease()
			if err != nil {
				return fmt.Errorf("supervisor: child exited unexpectedly: %w", err)
			}
			return errors.New("supervisor: child exited unexpectedly with status 0")

		case <-ticker.C:
			if err := s.renew(ctx); err != nil {
				// Fail-closed fencing: immediately withdraw readiness and terminate
				// the writer process so two writers can never run concurrently.
				s.cfg.Logger.Error("lease renewal failed; fencing child process", "err", err)
				s.ready.Store(false)
				s.setState(StateDraining)
				s.terminateChild(cmd, childDone)
				return fmt.Errorf("%w: %v", ErrLeaseLost, err)
			}
		}
	}
}

func (s *Supervisor) acquireLoop(ctx context.Context) error {
	for {
		acquired, err := s.tryAcquire(ctx)
		if err != nil {
			s.cfg.Logger.Warn("lease acquire attempt failed", "err", err)
		} else if acquired {
			s.cfg.Logger.Info("acquired lease", "namespace", s.cfg.Namespace, "lease", s.cfg.LeaseName, "holder", s.cfg.HolderIdentity)
			return nil
		}

		timer := time.NewTimer(s.cfg.RetryPeriod)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Supervisor) tryAcquire(ctx context.Context) (bool, error) {
	now := s.cfg.Now().UTC()
	nowStr := formatMicroTime(now)
	durSec := int32(s.cfg.LeaseDuration.Seconds())
	if durSec < 1 {
		durSec = 1
	}

	existing, err := s.lease.Get(ctx, s.cfg.Namespace, s.cfg.LeaseName)
	if err != nil {
		if !errors.Is(err, k8sclient.ErrNotFound) {
			return false, err
		}
		created, createErr := s.lease.Create(ctx, &Lease{
			Metadata: ObjectMeta{
				Name:      s.cfg.LeaseName,
				Namespace: s.cfg.Namespace,
			},
			Spec: LeaseSpec{
				HolderIdentity:       stringPtr(s.cfg.HolderIdentity),
				LeaseDurationSeconds: int32Ptr(durSec),
				AcquireTime:          stringPtr(nowStr),
				RenewTime:            stringPtr(nowStr),
				LeaseTransitions:     int32Ptr(0),
			},
		})
		if createErr != nil {
			if errors.Is(createErr, k8sclient.ErrConflict) {
				return false, nil
			}
			return false, createErr
		}
		s.setObservedLease(created)
		return true, nil
	}

	holder := ""
	if existing.Spec.HolderIdentity != nil {
		holder = *existing.Spec.HolderIdentity
	}

	// Already held by us or released (empty holder).
	if holder == s.cfg.HolderIdentity || holder == "" {
		return s.takeOverLease(ctx, existing, holder != s.cfg.HolderIdentity, nowStr, durSec)
	}

	// Held by another identity: check expiry.
	if s.isLeaseExpired(existing, now) {
		return s.takeOverLease(ctx, existing, true, nowStr, durSec)
	}

	return false, nil
}

func (s *Supervisor) takeOverLease(ctx context.Context, existing *Lease, incrementTransitions bool, nowStr string, durSec int32) (bool, error) {
	updated := *existing
	updated.Spec.HolderIdentity = stringPtr(s.cfg.HolderIdentity)
	updated.Spec.LeaseDurationSeconds = int32Ptr(durSec)
	updated.Spec.AcquireTime = stringPtr(nowStr)
	updated.Spec.RenewTime = stringPtr(nowStr)
	if incrementTransitions {
		var tr int32
		if existing.Spec.LeaseTransitions != nil {
			tr = *existing.Spec.LeaseTransitions
		}
		updated.Spec.LeaseTransitions = int32Ptr(tr + 1)
	}
	res, err := s.lease.Update(ctx, &updated)
	if err != nil {
		if errors.Is(err, k8sclient.ErrConflict) {
			return false, nil
		}
		return false, err
	}
	s.setObservedLease(res)
	return true, nil
}

func (s *Supervisor) isLeaseExpired(lease *Lease, now time.Time) bool {
	if lease.Spec.RenewTime == nil || *lease.Spec.RenewTime == "" {
		return true
	}
	renewTime, err := parseMicroTime(*lease.Spec.RenewTime)
	if err != nil {
		return true
	}
	dur := s.cfg.LeaseDuration
	if lease.Spec.LeaseDurationSeconds != nil && *lease.Spec.LeaseDurationSeconds > 0 {
		dur = time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
	}
	return now.After(renewTime.Add(dur))
}

func (s *Supervisor) renew(ctx context.Context) error {
	renewCtx, cancel := context.WithTimeout(ctx, s.cfg.RenewInterval)
	defer cancel()

	current, err := s.lease.Get(renewCtx, s.cfg.Namespace, s.cfg.LeaseName)
	if err != nil {
		return fmt.Errorf("get lease: %w", err)
	}
	holder := ""
	if current.Spec.HolderIdentity != nil {
		holder = *current.Spec.HolderIdentity
	}
	if holder != s.cfg.HolderIdentity {
		return fmt.Errorf("lease held by %q, expected %q", holder, s.cfg.HolderIdentity)
	}

	nowStr := formatMicroTime(s.cfg.Now().UTC())
	durSec := int32(s.cfg.LeaseDuration.Seconds())
	if durSec < 1 {
		durSec = 1
	}
	updated := *current
	updated.Spec.RenewTime = stringPtr(nowStr)
	updated.Spec.LeaseDurationSeconds = int32Ptr(durSec)

	res, err := s.lease.Update(renewCtx, &updated)
	if err != nil {
		return fmt.Errorf("update lease: %w", err)
	}
	s.setObservedLease(res)
	return nil
}

func (s *Supervisor) releaseLease() {
	obs := s.getObservedLease()
	if obs == nil {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	current, err := s.lease.Get(releaseCtx, s.cfg.Namespace, s.cfg.LeaseName)
	if err != nil {
		s.cfg.Logger.Warn("failed to fetch lease for release", "err", err)
		return
	}
	if current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != s.cfg.HolderIdentity {
		return
	}
	updated := *current
	updated.Spec.HolderIdentity = stringPtr("")
	updated.Spec.AcquireTime = nil
	updated.Spec.RenewTime = nil
	if _, err := s.lease.Update(releaseCtx, &updated); err != nil {
		s.cfg.Logger.Warn("failed to release lease", "err", err)
		return
	}
	s.cfg.Logger.Info("released lease cleanly", "namespace", s.cfg.Namespace, "lease", s.cfg.LeaseName)
}

func (s *Supervisor) terminateChild(cmd *exec.Cmd, childDone <-chan error) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pgid := cmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGTERM)

	timer := time.NewTimer(s.cfg.StopGracePeriod)
	defer timer.Stop()

	select {
	case <-childDone:
		s.cfg.Logger.Info("managed child exited gracefully", "pid", pgid)
		return
	case <-timer.C:
		s.cfg.Logger.Warn("managed child did not exit in grace period; sending SIGKILL", "pid", pgid)
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-childDone
	}
}
