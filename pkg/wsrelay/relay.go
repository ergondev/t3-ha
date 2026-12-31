package wsrelay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Upstream describes a named blue/green backend slot.
type Upstream struct {
	Name        string
	Target      *url.URL
	ProbeTarget *url.URL
	ReadyPath   string
	proxy       *httputil.ReverseProxy
	mu          sync.Mutex
	activeHTTP  atomic.Int64
	activeWS    atomic.Int64
	wsConns     map[*trackedConn]struct{}

	drainMu     sync.Mutex
	drainCancel context.CancelFunc
	drainGen    uint64
}

func (u *Upstream) cancelDrain() {
	u.drainMu.Lock()
	u.drainGen++
	if u.drainCancel != nil {
		u.drainCancel()
		u.drainCancel = nil
	}
	u.drainMu.Unlock()
}

func (u *Upstream) startDrain(parent context.Context) (context.Context, uint64) {
	u.drainMu.Lock()
	defer u.drainMu.Unlock()
	if u.drainCancel != nil {
		u.drainCancel()
	}
	u.drainGen++
	ctx, cancel := context.WithCancel(parent)
	u.drainCancel = cancel
	return ctx, u.drainGen
}

func (u *Upstream) isDrainCurrent(gen uint64) bool {
	u.drainMu.Lock()
	defer u.drainMu.Unlock()
	return u.drainGen == gen
}

type trackedConn struct {
	mu     sync.Mutex
	closed bool
	cancel context.CancelFunc
	client net.Conn
	server net.Conn
}

func newTrackedConn(cancel context.CancelFunc) *trackedConn {
	return &trackedConn{cancel: cancel}
}

func (tc *trackedConn) setServer(c net.Conn) bool {
	tc.mu.Lock()
	if tc.closed {
		tc.mu.Unlock()
		_ = c.Close()
		return false
	}
	tc.server = c
	tc.mu.Unlock()
	return true
}

func (tc *trackedConn) setClient(c net.Conn) bool {
	tc.mu.Lock()
	if tc.closed {
		tc.mu.Unlock()
		_ = c.Close()
		return false
	}
	tc.client = c
	tc.mu.Unlock()
	return true
}

func (tc *trackedConn) isClosed() bool {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.closed
}

func (tc *trackedConn) close() {
	tc.mu.Lock()
	if tc.closed {
		tc.mu.Unlock()
		return
	}
	tc.closed = true
	cancel := tc.cancel
	client := tc.client
	server := tc.server
	tc.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if client != nil {
		_ = client.Close()
	}
	if server != nil {
		_ = server.Close()
	}
}

func newUpstream(name string, rawURL string, rawProbeURL string, readyPath string) (*Upstream, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("wsrelay: parse upstream %q url %q: %w", name, rawURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("wsrelay: upstream %q url scheme must be http or https, got %q", name, u.Scheme)
	}
	probeTarget := u
	if rawProbeURL != "" {
		pu, err := url.Parse(rawProbeURL)
		if err != nil {
			return nil, fmt.Errorf("wsrelay: parse upstream %q probe url %q: %w", name, rawProbeURL, err)
		}
		if pu.Scheme != "http" && pu.Scheme != "https" {
			return nil, fmt.Errorf("wsrelay: upstream %q probe url scheme must be http or https, got %q", name, pu.Scheme)
		}
		probeTarget = pu
	}
	if readyPath == "" {
		readyPath = "/readyz"
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	return &Upstream{
		Name:        name,
		Target:      u,
		ProbeTarget: probeTarget,
		ReadyPath:   readyPath,
		proxy:       proxy,
		wsConns:     make(map[*trackedConn]struct{}),
	}, nil
}

func (u *Upstream) trackWS(tc *trackedConn) {
	u.mu.Lock()
	u.wsConns[tc] = struct{}{}
	u.mu.Unlock()
	u.activeWS.Add(1)
}

func (u *Upstream) untrackWS(tc *trackedConn) {
	u.mu.Lock()
	delete(u.wsConns, tc)
	u.mu.Unlock()
	u.activeWS.Add(-1)
}

func (u *Upstream) closeAllWS() int {
	u.mu.Lock()
	conns := make([]*trackedConn, 0, len(u.wsConns))
	for tc := range u.wsConns {
		conns = append(conns, tc)
	}
	u.mu.Unlock()
	for _, tc := range conns {
		tc.close()
	}
	return len(conns)
}

func (u *Upstream) activeTotal() int64 {
	return u.activeHTTP.Load() + u.activeWS.Load()
}

// Config configures a blue-green WebSocket/HTTP Relay.
type Config struct {
	Upstreams            map[string]string
	ProbeURLs            map[string]string
	InitialActive        string
	ReadyPath            string
	AutoFailover         bool
	LeaderProbePath      string
	FailoverInterval     time.Duration
	FailoverRetryTimeout time.Duration
	AdminToken           string
	ProbeTimeout         time.Duration
	DrainTimeout         time.Duration
	ShutdownTimeout      time.Duration
	HTTPClient           *http.Client
	Logger               *slog.Logger
}

// Status reports the relay's current routing and connection state.
type Status struct {
	Active          string                    `json:"active"`
	Ready           bool                      `json:"ready"`
	AutoFailover    bool                      `json:"autoFailover,omitempty"`
	UpstreamHealthy bool                      `json:"upstreamHealthy"`
	Upstreams       map[string]UpstreamStatus `json:"upstreams"`
}

// UpstreamStatus reports connection counts for a single upstream slot.
type UpstreamStatus struct {
	URL        string `json:"url"`
	ActiveHTTP int64  `json:"activeHttp"`
	ActiveWS   int64  `json:"activeWs"`
}

const (
	failoverRetryBackoff = 50 * time.Millisecond
	maxRetryBodyBytes    = 1 << 20 // 1 MiB
)

// Relay is a blue-green HTTP and WebSocket reverse proxy with readiness-checked
// switchover, optional automatic leader-following failover, and graceful connection draining.
type Relay struct {
	cfg            Config
	upstreams      map[string]*Upstream
	httpClient     *http.Client
	proxyTransport *http.Transport
	dialContext    func(ctx context.Context, network, addr string) (net.Conn, error)
	failoverProxy  *httputil.ReverseProxy
	active         atomic.Pointer[Upstream]
	switchMu       sync.Mutex

	probeMu       sync.Mutex
	probeInFlight chan struct{}

	notReady        atomic.Bool
	upstreamHealthy atomic.Bool

	stateMu       sync.Mutex
	draining      bool
	inflight      int64
	drainedCh     chan struct{}
	drainedClosed bool

	drainCtx    context.Context
	drainCancel context.CancelFunc
}

// New constructs a Relay from cfg.
func New(cfg Config) (*Relay, error) {
	if len(cfg.Upstreams) == 0 {
		return nil, errors.New("wsrelay: at least one upstream is required")
	}
	if cfg.InitialActive == "" {
		return nil, errors.New("wsrelay: InitialActive is required")
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 3 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 15 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 18 * time.Second
	}
	if cfg.AutoFailover {
		if cfg.LeaderProbePath == "" {
			cfg.LeaderProbePath = "/leaderz"
		}
		if cfg.FailoverInterval <= 0 {
			cfg.FailoverInterval = 1 * time.Second
		}
		if cfg.FailoverRetryTimeout <= 0 {
			cfg.FailoverRetryTimeout = 15 * time.Second
		}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.ProbeTimeout}
	}

	ups := make(map[string]*Upstream, len(cfg.Upstreams))
	for name, rawURL := range cfg.Upstreams {
		up, err := newUpstream(name, rawURL, cfg.ProbeURLs[name], cfg.ReadyPath)
		if err != nil {
			return nil, err
		}
		ups[name] = up
	}
	initial, ok := ups[cfg.InitialActive]
	if !ok {
		return nil, fmt.Errorf("wsrelay: InitialActive %q not found in Upstreams", cfg.InitialActive)
	}

	var proxyTransport *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		proxyTransport = dt.Clone()
	} else {
		proxyTransport = &http.Transport{}
	}
	baseDialer := &net.Dialer{
		Timeout:   cfg.ProbeTimeout,
		KeepAlive: 30 * time.Second,
	}

	drainCtx, drainCancel := context.WithCancel(context.Background())
	r := &Relay{
		cfg:            cfg,
		upstreams:      ups,
		httpClient:     hc,
		proxyTransport: proxyTransport,
		dialContext:    baseDialer.DialContext,
		drainedCh:      make(chan struct{}),
		drainCtx:       drainCtx,
		drainCancel:    drainCancel,
	}
	proxyTransport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialTimeout := cfg.ProbeTimeout
		if dl, ok := ctx.Value(failoverDeadlineKey{}).(time.Time); ok {
			rem := time.Until(dl)
			if rem <= 0 {
				return nil, context.DeadlineExceeded
			}
			if rem < dialTimeout {
				dialTimeout = rem
			}
		}
		dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
		defer cancel()
		return r.dialContext(dialCtx, network, addr)
	}
	r.failoverProxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			if cur := r.active.Load(); cur != nil {
				pr.SetURL(cur.Target)
			}
			// Preserve the client's original Host header (matching NewSingleHostReverseProxy).
			pr.Out.Host = pr.In.Host
			// Preserve incoming X-Forwarded-For chain before appending the peer IP.
			if xff := pr.In.Header["X-Forwarded-For"]; len(xff) > 0 {
				pr.Out.Header["X-Forwarded-For"] = append([]string(nil), xff...)
			}
			pr.SetXForwarded()
			// Preserve upstream proxy/ingress X-Forwarded-Proto and X-Forwarded-Host when supplied.
			if proto := pr.In.Header.Get("X-Forwarded-Proto"); proto != "" {
				pr.Out.Header.Set("X-Forwarded-Proto", proto)
			}
			if host := pr.In.Header.Get("X-Forwarded-Host"); host != "" {
				pr.Out.Header.Set("X-Forwarded-Host", host)
			}
		},
		Transport: &failoverRoundTripper{relay: r},
	}
	r.active.Store(initial)
	if !cfg.AutoFailover {
		r.upstreamHealthy.Store(true)
	}
	return r, nil
}

// Active returns the name of the currently active upstream.
func (r *Relay) Active() string {
	if cur := r.active.Load(); cur != nil {
		return cur.Name
	}
	return ""
}

func (r *Relay) isDraining() bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return r.draining
}

// Ready reports whether the relay is ready to receive new traffic from Kubernetes
// Services. It returns false once MarkNotReady or BeginDrain is called, or when
// AutoFailover is enabled and no upstream currently reports healthy on LeaderProbePath.
func (r *Relay) Ready() bool {
	if r.notReady.Load() || r.isDraining() {
		return false
	}
	if r.active.Load() == nil {
		return false
	}
	if r.cfg.AutoFailover && !r.upstreamHealthy.Load() {
		return false
	}
	return true
}

// Status returns a snapshot of the relay's active upstream and connection counts.
func (r *Relay) Status() Status {
	st := Status{
		Active:          r.Active(),
		Ready:           r.Ready(),
		AutoFailover:    r.cfg.AutoFailover,
		UpstreamHealthy: r.upstreamHealthy.Load(),
		Upstreams:       make(map[string]UpstreamStatus, len(r.upstreams)),
	}
	for name, up := range r.upstreams {
		st.Upstreams[name] = UpstreamStatus{
			URL:        up.Target.String(),
			ActiveHTTP: up.activeHTTP.Load(),
			ActiveWS:   up.activeWS.Load(),
		}
	}
	return st
}

// ProbeUpstream checks the target upstream's readiness endpoint.
func (r *Relay) ProbeUpstream(ctx context.Context, up *Upstream) error {
	return r.probeUpstreamPath(ctx, up, up.ReadyPath)
}

func (r *Relay) probeUpstreamPath(ctx context.Context, up *Upstream, path string) error {
	probeCtx, cancel := context.WithTimeout(ctx, r.cfg.ProbeTimeout)
	defer cancel()

	base := up.ProbeTarget
	if base == nil {
		base = up.Target
	}
	probeURL := base.ResolveReference(&url.URL{Path: path})
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, probeURL.String(), nil)
	if err != nil {
		return err
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("probe %s (%s): %w", up.Name, probeURL.String(), err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("probe %s (%s): status %d", up.Name, probeURL.String(), resp.StatusCode)
	}
	return nil
}

// ReconcileLeader probes all upstreams on LeaderProbePath, switches the active
// slot to a healthy leader if the current active slot is not leader, and updates
// upstream health so /readyz fails (503) whenever no upstream is currently leader.
func (r *Relay) ReconcileLeader(ctx context.Context) {
	if r.drainCtx.Err() != nil {
		return
	}
	path := r.cfg.LeaderProbePath
	if path == "" {
		path = "/leaderz"
	}

	names := make([]string, 0, len(r.upstreams))
	for name := range r.upstreams {
		names = append(names, name)
	}
	sort.Strings(names)

	healthy := make(map[string]bool, len(names))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, name := range names {
		up := r.upstreams[name]
		wg.Add(1)
		go func(u *Upstream) {
			defer wg.Done()
			ok := r.probeUpstreamPath(ctx, u, path) == nil
			mu.Lock()
			healthy[u.Name] = ok
			mu.Unlock()
		}(up)
	}
	wg.Wait()

	r.switchMu.Lock()
	defer r.switchMu.Unlock()

	if r.drainCtx.Err() != nil {
		return
	}

	cur := r.active.Load()
	if cur != nil && healthy[cur.Name] {
		r.upstreamHealthy.Store(true)
		return
	}

	for _, name := range names {
		if !healthy[name] {
			continue
		}
		next := r.upstreams[name]
		next.cancelDrain()
		r.active.Store(next)
		r.upstreamHealthy.Store(true)
		if cur != nil && cur.Name != next.Name {
			r.cfg.Logger.Info("auto-failover switched active upstream", "from", cur.Name, "to", next.Name)
			dCtx, gen := cur.startDrain(r.drainCtx)
			go r.drainUpstream(dCtx, cur, gen, r.cfg.DrainTimeout)
		}
		return
	}

	if r.upstreamHealthy.Swap(false) {
		r.cfg.Logger.Warn("no healthy leader upstream found; marking relay not ready")
	}
}

// probeLeadersOnce triggers at most one concurrent out-of-band leader probe
// across all waiting callers, coalescing bursts of failover retries.
func (r *Relay) probeLeadersOnce(ctx context.Context) {
	if !r.cfg.AutoFailover {
		return
	}
	r.probeMu.Lock()
	if r.probeInFlight != nil {
		ch := r.probeInFlight
		r.probeMu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		return
	}
	ch := make(chan struct{})
	r.probeInFlight = ch
	r.probeMu.Unlock()

	probeCtx, cancel := context.WithTimeout(r.drainCtx, r.cfg.ProbeTimeout)
	go func() {
		defer func() {
			cancel()
			r.probeMu.Lock()
			r.probeInFlight = nil
			r.probeMu.Unlock()
			close(ch)
		}()
		r.ReconcileLeader(probeCtx)
	}()

	select {
	case <-ch:
	case <-ctx.Done():
	}
}

func (r *Relay) failoverRetryTimeout() time.Duration {
	if !r.cfg.AutoFailover || r.cfg.FailoverRetryTimeout <= 0 {
		return 0
	}
	return r.cfg.FailoverRetryTimeout
}

type failoverDeadlineKey struct{}

func isIdempotentMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func (r *Relay) shouldRetryFailover(retryTimeout time.Duration, deadline time.Time, ctx context.Context) bool {
	return retryTimeout > 0 && time.Now().Before(deadline) && ctx.Err() == nil && r.drainCtx.Err() == nil
}

func (r *Relay) waitRetryBackoff(ctx context.Context) bool {
	timer := time.NewTimer(failoverRetryBackoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil && r.drainCtx.Err() == nil
	case <-ctx.Done():
		return false
	case <-r.drainCtx.Done():
		return false
	}
}

type trackedBody struct {
	io.ReadCloser
	once    sync.Once
	onClose func()
}

func (tb *trackedBody) Close() error {
	err := tb.ReadCloser.Close()
	tb.once.Do(tb.onClose)
	return err
}

type bodyReadTracker struct {
	rc      io.ReadCloser
	readAny atomic.Bool
}

func (b *bodyReadTracker) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.readAny.Store(true)
	}
	return n, err
}

func (b *bodyReadTracker) Close() error {
	// Closed by failoverRoundTripper once all attempts complete so dial-error
	// retries can reuse the unread body.
	return nil
}

func (b *bodyReadTracker) wasRead() bool {
	return b.readAny.Load()
}

type failoverRoundTripper struct {
	relay *Relay
}

func (rt *failoverRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r := rt.relay
	retryTimeout := r.failoverRetryTimeout()

	if retryTimeout == 0 {
		up := r.active.Load()
		if up == nil {
			return nil, errors.New("wsrelay: no active upstream")
		}
		attemptReq := req.Clone(req.Context())
		attemptReq.URL.Scheme = up.Target.Scheme
		attemptReq.URL.Host = up.Target.Host
		up.activeHTTP.Add(1)
		resp, err := r.proxyTransport.RoundTrip(attemptReq)
		if err != nil {
			up.activeHTTP.Add(-1)
			return nil, err
		}
		resp.Body = &trackedBody{
			ReadCloser: resp.Body,
			onClose:    func() { up.activeHTTP.Add(-1) },
		}
		return resp, nil
	}

	origBody := req.Body
	var (
		hasBufferedBody bool
		bufferedBody    []byte
		tracker         *bodyReadTracker
	)
	if origBody != nil && origBody != http.NoBody {
		defer origBody.Close()
		if req.ContentLength >= 0 && req.ContentLength <= maxRetryBodyBytes {
			b, err := io.ReadAll(io.LimitReader(origBody, maxRetryBodyBytes+1))
			if err != nil {
				return nil, err
			}
			bufferedBody = b
			hasBufferedBody = true
		} else {
			tracker = &bodyReadTracker{rc: origBody}
		}
	}

	canRetryBody := func() bool {
		return hasBufferedBody || origBody == nil || origBody == http.NoBody || (tracker != nil && !tracker.wasRead())
	}

	deadline := time.Now().Add(retryTimeout)
	retryCtx, retryCancel := context.WithDeadline(req.Context(), deadline)
	defer retryCancel()

	var lastErr error
	for {
		if r.drainCtx.Err() != nil {
			return nil, errors.New("wsrelay: relay is draining")
		}
		if err := req.Context().Err(); err != nil {
			return nil, err
		}

		if r.cfg.AutoFailover && !r.upstreamHealthy.Load() {
			r.probeLeadersOnce(retryCtx)
			if !r.upstreamHealthy.Load() {
				if !time.Now().Before(deadline) || !r.waitRetryBackoff(retryCtx) {
					if lastErr != nil {
						return nil, lastErr
					}
					return nil, fmt.Errorf("wsrelay: no healthy leader within %v", retryTimeout)
				}
				continue
			}
		}

		up := r.active.Load()
		if up == nil {
			if time.Now().Before(deadline) && r.waitRetryBackoff(retryCtx) {
				continue
			}
			return nil, errors.New("wsrelay: no active upstream")
		}

		var wroteAny atomic.Bool
		attemptCtx := context.WithValue(req.Context(), failoverDeadlineKey{}, deadline)
		attemptCtx = httptrace.WithClientTrace(attemptCtx, &httptrace.ClientTrace{
			WroteHeaders: func() { wroteAny.Store(true) },
			WroteRequest: func(httptrace.WroteRequestInfo) { wroteAny.Store(true) },
		})
		attemptReq := req.Clone(attemptCtx)
		attemptReq.URL.Scheme = up.Target.Scheme
		attemptReq.URL.Host = up.Target.Host
		if hasBufferedBody {
			attemptReq.Body = io.NopCloser(bytes.NewReader(bufferedBody))
			attemptReq.ContentLength = int64(len(bufferedBody))
			attemptReq.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(bufferedBody)), nil
			}
		} else if tracker != nil {
			attemptReq.Body = tracker
		}

		up.activeHTTP.Add(1)
		resp, err := r.proxyTransport.RoundTrip(attemptReq)
		if err == nil {
			if (resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable) &&
				isIdempotentMethod(req.Method) && canRetryBody() && r.shouldRetryFailover(retryTimeout, deadline, req.Context()) {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				up.activeHTTP.Add(-1)
				lastErr = fmt.Errorf("wsrelay: upstream %s returned status %d", up.Name, resp.StatusCode)
				r.probeLeadersOnce(retryCtx)
				if r.upstreamHealthy.Load() && r.active.Load() != up {
					continue
				}
				if r.waitRetryBackoff(retryCtx) {
					continue
				}
				return nil, lastErr
			}
			resp.Body = &trackedBody{
				ReadCloser: resp.Body,
				onClose:    func() { up.activeHTTP.Add(-1) },
			}
			return resp, nil
		}

		up.activeHTTP.Add(-1)
		lastErr = err
		// Never replay a non-idempotent request (e.g. POST) once headers/body were written
		// to the upstream connection, since the upstream may have already executed it.
		canRetryMethod := !wroteAny.Load() || isIdempotentMethod(req.Method)
		if !canRetryMethod || !canRetryBody() || !r.shouldRetryFailover(retryTimeout, deadline, req.Context()) {
			return nil, err
		}
		r.probeLeadersOnce(retryCtx)
		if r.upstreamHealthy.Load() && r.active.Load() != up {
			continue
		}
		if !r.waitRetryBackoff(retryCtx) {
			return nil, lastErr
		}
	}
}

// RunAutoFailover runs periodic leader probes until ctx is canceled.
func (r *Relay) RunAutoFailover(ctx context.Context) {
	if !r.cfg.AutoFailover {
		return
	}
	r.ReconcileLeader(ctx)
	ticker := time.NewTicker(r.cfg.FailoverInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.ReconcileLeader(ctx)
		}
	}
}

// Switch verifies the candidate upstream is ready, atomically routes new traffic
// to it, cancels any in-flight drain on it, and asynchronously drains existing
// connections on the previous upstream.
func (r *Relay) Switch(ctx context.Context, targetName string) error {
	r.switchMu.Lock()
	defer r.switchMu.Unlock()

	if r.isDraining() {
		return errors.New("wsrelay: relay is shutting down")
	}
	next, ok := r.upstreams[targetName]
	if !ok {
		return fmt.Errorf("wsrelay: unknown upstream %q", targetName)
	}
	prev := r.active.Load()
	if prev != nil && prev.Name == next.Name {
		return nil
	}

	probePath := next.ReadyPath
	if r.cfg.AutoFailover && r.cfg.LeaderProbePath != "" {
		probePath = r.cfg.LeaderProbePath
	}
	if err := r.probeUpstreamPath(ctx, next, probePath); err != nil {
		return fmt.Errorf("wsrelay: switchover rejected: %w", err)
	}

	// Cancel any stale drain goroutine for next before routing new traffic to it.
	next.cancelDrain()
	r.active.Store(next)
	r.upstreamHealthy.Store(true)
	r.cfg.Logger.Info("switched active upstream", "from", prev.Name, "to", next.Name)

	if prev != nil {
		dCtx, gen := prev.startDrain(r.drainCtx)
		go r.drainUpstream(dCtx, prev, gen, r.cfg.DrainTimeout)
	}
	return nil
}

func (r *Relay) drainUpstream(ctx context.Context, up *Upstream, gen uint64, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	for {
		if up.activeTotal() == 0 {
			r.cfg.Logger.Info("upstream drained cleanly", "upstream", up.Name)
			return
		}
		select {
		case <-ctx.Done():
			r.cfg.Logger.Info("upstream drain canceled because slot became active again or relay stopped", "upstream", up.Name)
			return
		case <-timer.C:
			r.switchMu.Lock()
			if ctx.Err() != nil || !up.isDrainCurrent(gen) || r.active.Load() == up {
				r.switchMu.Unlock()
				return
			}
			closed := up.closeAllWS()
			r.switchMu.Unlock()
			r.cfg.Logger.Warn("upstream drain timeout reached; closed remaining websocket sessions",
				"upstream", up.Name, "closed_ws", closed)
			return
		case <-ticker.C:
		}
	}
}

func (r *Relay) tryEnterRequest() (*Upstream, bool) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.draining {
		return nil, false
	}
	up := r.active.Load()
	if up == nil {
		return nil, false
	}
	r.inflight++
	return up, true
}

func (r *Relay) leaveRequest() {
	r.stateMu.Lock()
	r.inflight--
	if r.draining && r.inflight == 0 && !r.drainedClosed {
		r.drainedClosed = true
		close(r.drainedCh)
	}
	r.stateMu.Unlock()
}

// ProxyHandler routes HTTP and WebSocket upgrade requests to the active upstream.
func (r *Relay) ProxyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		up, ok := r.tryEnterRequest()
		if !ok {
			http.Error(w, "relay is draining or has no active upstream", http.StatusServiceUnavailable)
			return
		}
		defer r.leaveRequest()

		if isWebSocketUpgrade(req) {
			r.handleWebSocket(w, req, up)
			return
		}

		// Cancel in-flight HTTP proxy requests when WaitDrain force-closes after timeout.
		proxyCtx, cancel := context.WithCancel(req.Context())
		defer cancel()
		stopCancel := context.AfterFunc(r.drainCtx, cancel)
		defer stopCancel()

		r.failoverProxy.ServeHTTP(w, req.WithContext(proxyCtx))
	})
}

// ProbeHandler exposes only unauthenticated kubelet health and readiness probes
// (/healthz and /readyz) with no administrative control endpoints.
func (r *Relay) ProbeHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if r.Ready() {
			writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "active": r.Active()})
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready"})
	})
	return mux
}

func (r *Relay) authorizeAdmin(req *http.Request) bool {
	if r.cfg.AdminToken == "" {
		return true
	}
	auth := req.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) {
		return false
	}
	token := strings.TrimPrefix(auth, prefix)
	return subtle.ConstantTimeCompare([]byte(token), []byte(r.cfg.AdminToken)) == 1
}

// AdminHandler exposes administrative /status and POST /switch endpoints
// (protected by Bearer token when Config.AdminToken is configured) along with
// /healthz and /readyz.
func (r *Relay) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if r.Ready() {
			writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "active": r.Active()})
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready"})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, req *http.Request) {
		if !r.authorizeAdmin(req) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		writeJSON(w, http.StatusOK, r.Status())
	})
	mux.HandleFunc("POST /switch", func(w http.ResponseWriter, req *http.Request) {
		if !r.authorizeAdmin(req) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		var body struct {
			Target string `json:"target"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		if body.Target == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target is required"})
			return
		}
		if err := r.Switch(req.Context(), body.Target); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, r.Status())
	})
	return mux
}

// MarkNotReady flips /readyz to 503 immediately so Kubernetes stops sending new
// Service endpoints traffic while the relay continues proxying in-flight and
// propagating requests cleanly during shutdown-delay.
func (r *Relay) MarkNotReady() {
	r.notReady.Store(true)
}

// BeginDrain marks the relay not-ready and stops accepting new proxied requests.
func (r *Relay) BeginDrain() {
	r.notReady.Store(true)
	r.stateMu.Lock()
	r.draining = true
	if r.inflight == 0 && !r.drainedClosed {
		r.drainedClosed = true
		close(r.drainedCh)
	}
	r.stateMu.Unlock()
}

// WaitDrain waits for all active HTTP and WebSocket sessions to finish, or force-closes
// remaining sessions when timeout expires. WaitDrain is strictly bounded by timeout.
func (r *Relay) WaitDrain(timeout time.Duration) {
	r.BeginDrain()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-r.drainedCh:
		return
	case <-timer.C:
		for _, up := range r.upstreams {
			up.closeAllWS()
		}
		r.drainCancel()

		// Allow a tiny bounded grace for canceled goroutines to unwind without hanging.
		grace := 50 * time.Millisecond
		if timeout > 0 && timeout/4 < grace {
			grace = timeout / 4
		}
		if grace > 0 {
			graceTimer := time.NewTimer(grace)
			defer graceTimer.Stop()
			select {
			case <-r.drainedCh:
			case <-graceTimer.C:
			}
		}
	}
}

func isWebSocketUpgrade(req *http.Request) bool {
	return headerContainsToken(req.Header, "Connection", "upgrade") &&
		strings.EqualFold(strings.TrimSpace(req.Header.Get("Upgrade")), "websocket")
}

func headerContainsToken(h http.Header, key, token string) bool {
	for _, v := range h.Values(key) {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func (r *Relay) dialUpstream(ctx context.Context, target *url.URL) (net.Conn, error) {
	addr := target.Host
	if target.Port() == "" {
		if target.Scheme == "https" {
			addr += ":443"
		} else {
			addr += ":80"
		}
	}
	dialer := &net.Dialer{Timeout: r.cfg.ProbeTimeout}
	if target.Scheme == "https" {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{MinVersion: tls.VersionTLS12},
		}
		return tlsDialer.DialContext(ctx, "tcp", addr)
	}
	return dialer.DialContext(ctx, "tcp", addr)
}

func (r *Relay) handleWebSocket(w http.ResponseWriter, req *http.Request, initialUp *Upstream) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket hijacking not supported", http.StatusInternalServerError)
		return
	}

	proxyCtx, proxyCancel := context.WithCancel(req.Context())
	defer proxyCancel()
	stopCancel := context.AfterFunc(r.drainCtx, proxyCancel)
	defer stopCancel()

	retryTimeout := r.failoverRetryTimeout()
	var (
		deadline    time.Time
		retryCtx    context.Context
		retryCancel context.CancelFunc
	)
	if retryTimeout > 0 {
		deadline = time.Now().Add(retryTimeout)
		retryCtx, retryCancel = context.WithDeadline(proxyCtx, deadline)
		defer retryCancel()
	} else {
		retryCtx = proxyCtx
	}

	var (
		up            *Upstream
		tc            *trackedConn
		backendConn   net.Conn
		backendReader *bufio.Reader
		resp          *http.Response
	)

	for attempt := 0; ; attempt++ {
		if proxyCtx.Err() != nil {
			http.Error(w, "relay is draining", http.StatusServiceUnavailable)
			return
		}

		if retryTimeout > 0 && r.cfg.AutoFailover && !r.upstreamHealthy.Load() {
			r.probeLeadersOnce(retryCtx)
			if !r.upstreamHealthy.Load() {
				if !time.Now().Before(deadline) || !r.waitRetryBackoff(retryCtx) {
					http.Error(w, "no healthy leader upstream", http.StatusBadGateway)
					return
				}
				continue
			}
		}

		if attempt == 0 && retryTimeout == 0 {
			up = initialUp
		} else {
			up = r.active.Load()
		}
		if up == nil {
			if retryTimeout > 0 && time.Now().Before(deadline) && r.waitRetryBackoff(retryCtx) {
				continue
			}
			http.Error(w, "no active upstream", http.StatusServiceUnavailable)
			return
		}

		dialCtx, dialCancel := context.WithCancel(proxyCtx)
		tc = newTrackedConn(dialCancel)

		// Register BEFORE dialling so concurrent Switch/drainUpstream always sees and
		// can terminate this in-progress connection.
		up.trackWS(tc)

		// Recheck active slot after registration so a switchover that already completed
		// draining cannot miss this connection.
		if proxyCtx.Err() != nil {
			tc.close()
			up.untrackWS(tc)
			http.Error(w, "relay is draining", http.StatusServiceUnavailable)
			return
		}
		if r.active.Load() != up {
			tc.close()
			up.untrackWS(tc)
			if retryTimeout > 0 && time.Now().Before(deadline) {
				continue
			}
			http.Error(w, "upstream switched during upgrade", http.StatusServiceUnavailable)
			return
		}

		attemptDialCtx := dialCtx
		var attemptDialCancel context.CancelFunc
		if retryTimeout > 0 {
			attemptDialCtx, attemptDialCancel = context.WithDeadline(dialCtx, deadline)
		}
		var err error
		backendConn, err = r.dialUpstream(attemptDialCtx, up.Target)
		if attemptDialCancel != nil {
			attemptDialCancel()
		}
		if err != nil {
			tc.close()
			up.untrackWS(tc)
			if r.shouldRetryFailover(retryTimeout, deadline, proxyCtx) {
				r.probeLeadersOnce(retryCtx)
				if r.upstreamHealthy.Load() && r.active.Load() != up {
					continue
				}
				if r.waitRetryBackoff(retryCtx) {
					continue
				}
			}
			http.Error(w, "failed to connect to upstream", http.StatusBadGateway)
			return
		}
		if !tc.setServer(backendConn) {
			tc.close()
			up.untrackWS(tc)
			if r.shouldRetryFailover(retryTimeout, deadline, proxyCtx) {
				continue
			}
			http.Error(w, "upstream drained during connect", http.StatusServiceUnavailable)
			return
		}

		if retryTimeout > 0 {
			_ = backendConn.SetDeadline(deadline)
		}

		// Preserve client Host and forwarded headers on upgrade request.
		outReq := req.Clone(dialCtx)
		if outReq.Host == "" {
			outReq.Host = up.Target.Host
		}
		if clientIP, _, splitErr := net.SplitHostPort(req.RemoteAddr); splitErr == nil && clientIP != "" {
			if prior := outReq.Header.Get("X-Forwarded-For"); prior != "" {
				outReq.Header.Set("X-Forwarded-For", prior+", "+clientIP)
			} else {
				outReq.Header.Set("X-Forwarded-For", clientIP)
			}
		}
		outReq.Body = http.NoBody
		if err := outReq.Write(backendConn); err != nil {
			tc.close()
			up.untrackWS(tc)
			if r.shouldRetryFailover(retryTimeout, deadline, proxyCtx) {
				r.probeLeadersOnce(retryCtx)
				if r.upstreamHealthy.Load() && r.active.Load() != up {
					continue
				}
				if r.waitRetryBackoff(retryCtx) {
					continue
				}
			}
			http.Error(w, "failed to forward upgrade to upstream", http.StatusBadGateway)
			return
		}

		// Verify the upstream actually accepted the WebSocket upgrade with HTTP 101
		// Switching Protocols before hijacking clientConn and opening a raw bidirectional tunnel.
		backendReader = bufio.NewReader(backendConn)
		resp, err = http.ReadResponse(backendReader, outReq)
		if err != nil {
			tc.close()
			up.untrackWS(tc)
			if r.shouldRetryFailover(retryTimeout, deadline, proxyCtx) {
				r.probeLeadersOnce(retryCtx)
				if r.upstreamHealthy.Load() && r.active.Load() != up {
					continue
				}
				if r.waitRetryBackoff(retryCtx) {
					continue
				}
			}
			http.Error(w, "failed to read upstream upgrade response", http.StatusBadGateway)
			return
		}

		if (resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable) &&
			r.shouldRetryFailover(retryTimeout, deadline, proxyCtx) {
			_ = resp.Body.Close()
			tc.close()
			up.untrackWS(tc)
			r.probeLeadersOnce(retryCtx)
			if r.upstreamHealthy.Load() && r.active.Load() != up {
				continue
			}
			if r.waitRetryBackoff(retryCtx) {
				continue
			}
			http.Error(w, "upstream unavailable during failover", resp.StatusCode)
			return
		}

		if retryTimeout > 0 {
			_ = backendConn.SetDeadline(time.Time{})
		}
		break
	}

	defer func() {
		tc.close()
		up.untrackWS(tc)
	}()

	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		http.Error(w, "failed to hijack connection", http.StatusInternalServerError)
		return
	}
	if !tc.setClient(clientConn) {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return
	}

	if resp.StatusCode != http.StatusSwitchingProtocols {
		resp.Close = true
		resp.Header.Set("Connection", "close")
		_ = resp.Write(clientConn)
		_ = resp.Body.Close()
		return
	}

	// Forward the 101 status line and headers cleanly to the client.
	var hdr strings.Builder
	fmt.Fprintf(&hdr, "HTTP/%d.%d %s\r\n", resp.ProtoMajor, resp.ProtoMinor, resp.Status)
	_ = resp.Header.Write(&hdr)
	hdr.WriteString("\r\n")
	if _, err := io.WriteString(clientConn, hdr.String()); err != nil {
		return
	}

	// Relay any bytes already buffered, then pipe bidirectionally.
	var copyWG sync.WaitGroup
	copyWG.Add(2)

	go func() {
		defer copyWG.Done()
		if n := clientBuf.Reader.Buffered(); n > 0 {
			_, _ = io.CopyN(backendConn, clientBuf, int64(n))
		}
		_, _ = io.Copy(backendConn, clientConn)
		if cw, ok := backendConn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()

	go func() {
		defer copyWG.Done()
		if n := backendReader.Buffered(); n > 0 {
			_, _ = io.CopyN(clientConn, backendReader, int64(n))
		}
		_, _ = io.Copy(clientConn, backendConn)
		if cw, ok := clientConn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()

	copyWG.Wait()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
