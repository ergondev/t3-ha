package supervisor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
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

// errLeadershipLost marks a non-retryable loss of leadership (e.g. another holder took the Lease).
var errLeadershipLost = errors.New("leadership lost")

// Config configures a Supervisor instance.
type Config struct {
	Namespace            string
	LeaseName            string
	HolderIdentity       string
	LeaseDuration        time.Duration
	RenewDeadline        time.Duration
	RenewInterval        time.Duration
	RetryPeriod          time.Duration
	StopGracePeriod      time.Duration
	ProbeAddr            string
	AppReadyURL          string
	AppReadyPollInterval time.Duration
	AppReadyTimeout      time.Duration
	Command              []string
	Stdout               io.Writer
	Stderr               io.Writer
	Logger               *slog.Logger
	Now                  func() time.Time
}

// Validate applies safe defaults and enforces fail-closed fencing timing invariants.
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
	if c.LeaseDuration < time.Second {
		return fmt.Errorf("supervisor: LeaseDuration (%v) must be >= 1s", c.LeaseDuration)
	}
	publishedLeaseDuration := time.Duration(leaseDurationSeconds(c.LeaseDuration)) * time.Second
	if c.StopGracePeriod <= 0 {
		c.StopGracePeriod = publishedLeaseDuration / 3
		if c.StopGracePeriod < 10*time.Millisecond {
			c.StopGracePeriod = 10 * time.Millisecond
		}
	}
	if c.RenewDeadline <= 0 {
		c.RenewDeadline = publishedLeaseDuration / 2
		if c.RenewDeadline+c.StopGracePeriod >= publishedLeaseDuration {
			c.RenewDeadline = publishedLeaseDuration - c.StopGracePeriod - (publishedLeaseDuration / 10)
		}
	}
	if c.RenewInterval <= 0 {
		c.RenewInterval = c.RenewDeadline / 3
		if c.RenewInterval < 10*time.Millisecond {
			c.RenewInterval = 10 * time.Millisecond
		}
	}
	if c.RetryPeriod <= 0 {
		c.RetryPeriod = 2 * time.Second
	}
	if c.RenewDeadline <= 0 {
		return errors.New("supervisor: RenewDeadline must be > 0")
	}
	if c.RenewInterval <= 0 || c.RenewInterval >= c.RenewDeadline {
		return fmt.Errorf("supervisor: RenewInterval (%v) must be > 0 and < RenewDeadline (%v)", c.RenewInterval, c.RenewDeadline)
	}
	if c.RenewDeadline+c.StopGracePeriod >= publishedLeaseDuration {
		return fmt.Errorf("supervisor: RenewDeadline (%v) + StopGracePeriod (%v) must be strictly less than published LeaseDuration (%v)",
			c.RenewDeadline, c.StopGracePeriod, publishedLeaseDuration)
	}
	if c.ProbeAddr == "" {
		c.ProbeAddr = ":8081"
	}
	if c.AppReadyPollInterval <= 0 {
		c.AppReadyPollInterval = 250 * time.Millisecond
	}
	if c.AppReadyTimeout <= 0 {
		c.AppReadyTimeout = 2 * time.Second
	}
	if c.Stdout == nil {
		c.Stdout = os.Stdout
	}
	if c.Stderr == nil {
		c.Stderr = os.Stderr
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return nil
}

type observedRecord struct {
	holder      string
	renewTime   string
	transitions int32
}

// Supervisor guards a single-writer child process behind a Kubernetes Lease.
type Supervisor struct {
	cfg            Config
	lease          LeaseClient
	holderIdentity string

	leading  atomic.Bool
	appReady atomic.Bool

	mu          sync.RWMutex
	state       State
	observed    *Lease
	probeURL    string
	hasObserved bool
	obsRecord   observedRecord
	obsAt       time.Time

	killPGFn func(pgid int) bool
}

// New creates a Supervisor with a per-instance unique holder identity.
// Call Run to start probes, acquire the Lease, and supervise the child.
func New(cfg Config, leaseClient LeaseClient) (*Supervisor, error) {
	if leaseClient == nil {
		return nil, errors.New("supervisor: LeaseClient is required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	suffix, err := randomHex(8)
	if err != nil {
		return nil, fmt.Errorf("supervisor: generate unique holder identity: %w", err)
	}
	return &Supervisor{
		cfg:            cfg,
		lease:          leaseClient,
		holderIdentity: fmt.Sprintf("%s-%s", cfg.HolderIdentity, suffix),
		state:          StateStarting,
	}, nil
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// HolderIdentity returns the unique per-instance holder identity used on the Lease.
func (s *Supervisor) HolderIdentity() string {
	return s.holderIdentity
}

// Ready reports whether the supervisor pod is healthy and ready for Kubernetes
// StatefulSet rollouts: true when healthy standby (StateAcquiring) or active
// leader with the managed application ready, and false while starting, draining,
// or stopped.
func (s *Supervisor) Ready() bool {
	st := s.State()
	if st == StateAcquiring {
		return true
	}
	return st == StateLeading && s.leading.Load() && s.appReady.Load()
}

// LeaderReady reports whether this supervisor currently holds the Lease AND the
// managed application is ready to serve traffic (backed by /leaderz).
func (s *Supervisor) LeaderReady() bool {
	return s.leading.Load() && s.appReady.Load()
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

// Handler returns the HTTP probe handler exposing /healthz, /readyz, and /leaderz.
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
				"leader": s.LeaderReady(),
				"holder": s.holderIdentity,
			})
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "not_ready",
			"state":  s.State(),
			"leader": false,
		})
	})
	mux.HandleFunc("GET /leaderz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if s.LeaderReady() {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "leader",
				"state":  s.State(),
				"holder": s.holderIdentity,
			})
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "not_leader",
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
		s.leading.Store(false)
		s.appReady.Store(false)
		s.setState(StateStopped)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	s.setState(StateAcquiring)
	lastRenewed, err := s.acquireLoop(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return err
	}

	// Start the managed child process only after acquiring the Lease.
	cmd := exec.Command(s.cfg.Command[0], s.cfg.Command[1:]...)
	cmd.Stdout = s.cfg.Stdout
	cmd.Stderr = s.cfg.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		s.releaseLease()
		return fmt.Errorf("supervisor: start child: %w", err)
	}
	s.cfg.Logger.Info("started managed child", "pid", cmd.Process.Pid, "holder", s.holderIdentity)

	childDone := make(chan error, 1)
	go func() {
		childDone <- cmd.Wait()
	}()

	s.setState(StateLeading)
	s.leading.Store(true)

	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()
	if s.cfg.AppReadyURL == "" {
		s.appReady.Store(true)
	} else {
		go s.probeAppReadiness(probeCtx)
	}

	cleanDrain := func() error {
		s.cfg.Logger.Info("draining supervisor on shutdown signal")
		cancelProbe()
		s.leading.Store(false)
		s.appReady.Store(false)
		s.setState(StateDraining)
		if s.terminateChild(cmd, childDone, s.cfg.StopGracePeriod) {
			s.releaseLease()
		} else {
			s.cfg.Logger.Error("process group not confirmed empty after shutdown; leaving lease to expire naturally", "pgid", cmd.Process.Pid)
		}
		return nil
	}

	fenceChild := func(reason error) error {
		s.cfg.Logger.Error("lease renewal failed; fencing child process", "err", reason)
		cancelProbe()
		s.leading.Store(false)
		s.appReady.Store(false)
		s.setState(StateDraining)
		// Bound grace period so SIGKILL always completes strictly before published Lease expiry.
		publishedDur := time.Duration(leaseDurationSeconds(s.cfg.LeaseDuration)) * time.Second
		grace := s.cfg.StopGracePeriod
		remaining := lastRenewed.Add(publishedDur).Sub(s.cfg.Now())
		if remaining <= 0 {
			grace = 0
		} else if grace > remaining {
			grace = remaining
		}
		_ = s.terminateChild(cmd, childDone, grace)
		return fmt.Errorf("%w: %v", ErrLeaseLost, reason)
	}

	for {
		fenceDeadline := lastRenewed.Add(s.cfg.RenewDeadline)
		now := s.cfg.Now()
		if !now.Before(fenceDeadline) {
			return fenceChild(errors.New("renew deadline exceeded"))
		}

		waitDur := s.cfg.RenewInterval
		if rem := fenceDeadline.Sub(now); rem < waitDur {
			waitDur = rem
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return cleanDrain()

		case err := <-childDone:
			timer.Stop()
			cancelProbe()
			s.leading.Store(false)
			s.appReady.Store(false)
			s.setState(StateDraining)
			if s.killPG(cmd.Process.Pid) {
				s.releaseLease()
			} else {
				s.cfg.Logger.Error("process group not confirmed empty after child exit; leaving lease to expire naturally", "pgid", cmd.Process.Pid)
			}
			if err != nil {
				return fmt.Errorf("supervisor: child exited unexpectedly: %w", err)
			}
			return errors.New("supervisor: child exited unexpectedly with status 0")

		case <-timer.C:
			newLastRenewed, exited, childErr, err := s.renewUntilDeadline(ctx, fenceDeadline, childDone)
			if exited {
				cancelProbe()
				s.leading.Store(false)
				s.appReady.Store(false)
				s.setState(StateDraining)
				if s.killPG(cmd.Process.Pid) {
					s.releaseLease()
				} else {
					s.cfg.Logger.Error("process group not confirmed empty after child exit; leaving lease to expire naturally", "pgid", cmd.Process.Pid)
				}
				if childErr != nil {
					return fmt.Errorf("supervisor: child exited unexpectedly: %w", childErr)
				}
				return errors.New("supervisor: child exited unexpectedly with status 0")
			}
			if ctx.Err() != nil {
				return cleanDrain()
			}
			if err != nil {
				return fenceChild(err)
			}
			lastRenewed = newLastRenewed
		}
	}
}

func (s *Supervisor) probeAppReadiness(ctx context.Context) {
	hc := &http.Client{Timeout: s.cfg.AppReadyTimeout}
	check := func() bool {
		reqCtx, cancel := context.WithTimeout(ctx, s.cfg.AppReadyTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, s.cfg.AppReadyURL, nil)
		if err != nil {
			return false
		}
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}

	s.appReady.Store(check())
	ticker := time.NewTicker(s.cfg.AppReadyPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.appReady.Store(check())
		}
	}
}

// renewUntilDeadline retries transient renewal errors (409, 5xx, timeouts, network)
// until fenceDeadline is reached, ctx is canceled, leadership is lost, or the child exits.
func (s *Supervisor) renewUntilDeadline(ctx context.Context, fenceDeadline time.Time, childDone <-chan error) (time.Time, bool, error, error) {
	retryBackoff := s.cfg.RetryPeriod
	if half := s.cfg.RenewInterval / 2; half > 0 && half < retryBackoff {
		retryBackoff = half
	}
	if retryBackoff < 20*time.Millisecond {
		retryBackoff = 20 * time.Millisecond
	}

	var lastErr error
	for {
		if ctx.Err() != nil {
			return time.Time{}, false, nil, ctx.Err()
		}
		now := s.cfg.Now()
		remaining := fenceDeadline.Sub(now)
		if remaining <= 0 {
			if lastErr == nil {
				lastErr = errors.New("renew deadline exceeded")
			}
			return time.Time{}, false, nil, lastErr
		}

		attemptTimeout := s.cfg.RenewInterval
		if remaining < attemptTimeout {
			attemptTimeout = remaining
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		attemptStart := s.cfg.Now()
		err := s.renew(attemptCtx)
		cancel()

		if err == nil {
			return attemptStart, false, nil, nil
		}
		if ctx.Err() != nil {
			return time.Time{}, false, nil, ctx.Err()
		}
		if errors.Is(err, errLeadershipLost) {
			return time.Time{}, false, nil, err
		}

		lastErr = err
		s.cfg.Logger.Warn("transient lease renewal error; retrying before deadline",
			"err", err, "remaining", fenceDeadline.Sub(s.cfg.Now()))

		sleepDur := retryBackoff
		if rem := fenceDeadline.Sub(s.cfg.Now()); rem <= 0 {
			return time.Time{}, false, nil, lastErr
		} else if rem < sleepDur {
			sleepDur = rem
		}

		t := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			t.Stop()
			return time.Time{}, false, nil, ctx.Err()
		case childErr := <-childDone:
			t.Stop()
			return time.Time{}, true, childErr, nil
		case <-t.C:
		}
	}
}

func (s *Supervisor) acquireLoop(ctx context.Context) (time.Time, error) {
	for {
		attemptStart := s.cfg.Now()
		acquired, err := s.tryAcquire(ctx)
		if err != nil {
			s.cfg.Logger.Warn("lease acquire attempt failed", "err", err)
		} else if acquired {
			s.cfg.Logger.Info("acquired lease", "namespace", s.cfg.Namespace, "lease", s.cfg.LeaseName, "holder", s.holderIdentity)
			return attemptStart, nil
		}

		timer := time.NewTimer(s.cfg.RetryPeriod)
		select {
		case <-ctx.Done():
			timer.Stop()
			return time.Time{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Supervisor) tryAcquire(ctx context.Context) (bool, error) {
	durSec := leaseDurationSeconds(s.cfg.LeaseDuration)

	existing, err := s.lease.Get(ctx, s.cfg.Namespace, s.cfg.LeaseName)
	// Read the local monotonic clock strictly AFTER Get returns so a slow API
	// server response can never backdate the observation timestamp.
	now := s.cfg.Now()
	nowStr := formatMicroTime(now.UTC())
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
				HolderIdentity:       stringPtr(s.holderIdentity),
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

	// Already held by this exact instance or explicitly released (empty holder).
	if holder == s.holderIdentity || holder == "" {
		return s.takeOverLease(ctx, existing, holder != s.holderIdentity, nowStr, durSec)
	}

	// Held by another identity: determine expiry strictly via local monotonic observation
	// (client-go leader-election algorithm) so remote node clock skew can never cause split-brain.
	if s.isLeaseExpiredLocally(existing, now) {
		return s.takeOverLease(ctx, existing, true, nowStr, durSec)
	}

	return false, nil
}

func (s *Supervisor) takeOverLease(ctx context.Context, existing *Lease, incrementTransitions bool, nowStr string, durSec int32) (bool, error) {
	updated := *existing
	updated.Spec.HolderIdentity = stringPtr(s.holderIdentity)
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

// isLeaseExpiredLocally implements local monotonic observation of Lease transitions.
// Missing or malformed renewTime fails closed (never treated as expired).
func (s *Supervisor) isLeaseExpiredLocally(lease *Lease, now time.Time) bool {
	if lease.Spec.RenewTime == nil || *lease.Spec.RenewTime == "" {
		return false
	}
	if _, err := parseMicroTime(*lease.Spec.RenewTime); err != nil {
		return false
	}

	holder := ""
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	var transitions int32
	if lease.Spec.LeaseTransitions != nil {
		transitions = *lease.Spec.LeaseTransitions
	}
	rec := observedRecord{
		holder:      holder,
		renewTime:   *lease.Spec.RenewTime,
		transitions: transitions,
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasObserved || s.obsRecord != rec {
		s.hasObserved = true
		s.obsRecord = rec
		s.obsAt = now
		return false
	}

	dur := s.cfg.LeaseDuration
	if lease.Spec.LeaseDurationSeconds != nil && *lease.Spec.LeaseDurationSeconds > 0 {
		dur = time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
	}
	return now.Sub(s.obsAt) > dur
}

func (s *Supervisor) renew(ctx context.Context) error {
	current, err := s.lease.Get(ctx, s.cfg.Namespace, s.cfg.LeaseName)
	if err != nil {
		if errors.Is(err, k8sclient.ErrNotFound) {
			return fmt.Errorf("%w: lease deleted", errLeadershipLost)
		}
		return fmt.Errorf("get lease: %w", err)
	}
	holder := ""
	if current.Spec.HolderIdentity != nil {
		holder = *current.Spec.HolderIdentity
	}
	if holder != s.holderIdentity {
		return fmt.Errorf("%w: lease held by %q, expected %q", errLeadershipLost, holder, s.holderIdentity)
	}

	nowStr := formatMicroTime(s.cfg.Now().UTC())
	durSec := leaseDurationSeconds(s.cfg.LeaseDuration)
	updated := *current
	updated.Spec.RenewTime = stringPtr(nowStr)
	updated.Spec.LeaseDurationSeconds = int32Ptr(durSec)

	res, err := s.lease.Update(ctx, &updated)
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
	if current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != s.holderIdentity {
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

func (s *Supervisor) terminateChild(cmd *exec.Cmd, childDone <-chan error, grace time.Duration) bool {
	if cmd == nil || cmd.Process == nil {
		return true
	}
	pgid := cmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGTERM)

	if grace <= 0 {
		s.cfg.Logger.Warn("zero grace period remaining; sending SIGKILL immediately", "pgid", pgid)
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-childDone
		return s.killPG(pgid)
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case <-childDone:
		s.cfg.Logger.Info("managed child exited gracefully", "pid", pgid)
	case <-timer.C:
		s.cfg.Logger.Warn("managed child did not exit in grace period; sending SIGKILL", "pgid", pgid)
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-childDone
	}
	// Always SIGKILL the entire process group, reap orphaned descendants, and
	// verify no processes remain before callers may release the Lease.
	return s.killPG(pgid)
}

func (s *Supervisor) killPG(pgid int) bool {
	if s.killPGFn != nil {
		return s.killPGFn(pgid)
	}
	return s.killProcessGroup(pgid)
}

// killProcessGroup sends SIGKILL to the entire process group, reaps reparented
// zombie descendants (critical when running as PID 1 or subreaper), and returns
// true only when syscall.Kill(-pgid, 0) confirms ESRCH (group is empty).
func (s *Supervisor) killProcessGroup(pgid int) bool {
	if pgid <= 0 {
		return true
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reapProcessGroup(pgid)
		if os.Getpid() == 1 {
			reapOrphans()
		}
		err := syscall.Kill(-pgid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return true
		}
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		time.Sleep(5 * time.Millisecond)
	}
	reapProcessGroup(pgid)
	if os.Getpid() == 1 {
		reapOrphans()
	}
	return errors.Is(syscall.Kill(-pgid, 0), syscall.ESRCH)
}

func reapProcessGroup(pgid int) {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-pgid, &ws, syscall.WNOHANG, nil)
		if pid > 0 {
			continue
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return
	}
}

func reapOrphans() {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		if pid > 0 {
			continue
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return
	}
}

func leaseDurationSeconds(d time.Duration) int32 {
	sec := int32(d / time.Second)
	if sec < 1 {
		return 1
	}
	return sec
}
