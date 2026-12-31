package wsrelay

import (
	"bufio"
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
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Upstream describes a named blue/green backend slot.
type Upstream struct {
	Name       string
	Target     *url.URL
	ReadyPath  string
	proxy      *httputil.ReverseProxy
	mu         sync.Mutex
	activeHTTP atomic.Int64
	activeWS   atomic.Int64
	wsConns    map[*trackedConn]struct{}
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

func newUpstream(name string, rawURL string, readyPath string) (*Upstream, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("wsrelay: parse upstream %q url %q: %w", name, rawURL, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("wsrelay: upstream %q url scheme must be http or https, got %q", name, u.Scheme)
	}
	if readyPath == "" {
		readyPath = "/readyz"
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	return &Upstream{
		Name:      name,
		Target:    u,
		ReadyPath: readyPath,
		proxy:     proxy,
		wsConns:   make(map[*trackedConn]struct{}),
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
	Upstreams       map[string]string
	InitialActive   string
	ReadyPath       string
	AdminToken      string
	ProbeTimeout    time.Duration
	DrainTimeout    time.Duration
	ShutdownTimeout time.Duration
	HTTPClient      *http.Client
	Logger          *slog.Logger
}

// Status reports the relay's current routing and connection state.
type Status struct {
	Active    string                    `json:"active"`
	Ready     bool                      `json:"ready"`
	Upstreams map[string]UpstreamStatus `json:"upstreams"`
}

// UpstreamStatus reports connection counts for a single upstream slot.
type UpstreamStatus struct {
	URL        string `json:"url"`
	ActiveHTTP int64  `json:"activeHttp"`
	ActiveWS   int64  `json:"activeWs"`
}

// Relay is a blue-green HTTP and WebSocket reverse proxy with readiness-checked
// switchover and graceful connection draining.
type Relay struct {
	cfg        Config
	upstreams  map[string]*Upstream
	httpClient *http.Client
	active     atomic.Pointer[Upstream]
	switchMu   sync.Mutex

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
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.ProbeTimeout}
	}

	ups := make(map[string]*Upstream, len(cfg.Upstreams))
	for name, rawURL := range cfg.Upstreams {
		up, err := newUpstream(name, rawURL, cfg.ReadyPath)
		if err != nil {
			return nil, err
		}
		ups[name] = up
	}
	initial, ok := ups[cfg.InitialActive]
	if !ok {
		return nil, fmt.Errorf("wsrelay: InitialActive %q not found in Upstreams", cfg.InitialActive)
	}

	drainCtx, drainCancel := context.WithCancel(context.Background())
	r := &Relay{
		cfg:         cfg,
		upstreams:   ups,
		httpClient:  hc,
		drainedCh:   make(chan struct{}),
		drainCtx:    drainCtx,
		drainCancel: drainCancel,
	}
	r.active.Store(initial)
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

// Ready reports whether the relay is accepting new traffic.
func (r *Relay) Ready() bool {
	return !r.isDraining() && r.active.Load() != nil
}

// Status returns a snapshot of the relay's active upstream and connection counts.
func (r *Relay) Status() Status {
	st := Status{
		Active:    r.Active(),
		Ready:     r.Ready(),
		Upstreams: make(map[string]UpstreamStatus, len(r.upstreams)),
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
	probeCtx, cancel := context.WithTimeout(ctx, r.cfg.ProbeTimeout)
	defer cancel()

	probeURL := up.Target.ResolveReference(&url.URL{Path: up.ReadyPath})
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

// Switch verifies the candidate upstream is ready, atomically routes new traffic
// to it, and asynchronously drains existing connections on the previous upstream.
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

	if err := r.ProbeUpstream(ctx, next); err != nil {
		return fmt.Errorf("wsrelay: switchover rejected: %w", err)
	}

	r.active.Store(next)
	r.cfg.Logger.Info("switched active upstream", "from", prev.Name, "to", next.Name)

	if prev != nil {
		go r.drainUpstream(prev, r.cfg.DrainTimeout)
	}
	return nil
}

func (r *Relay) drainUpstream(up *Upstream, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if up.activeTotal() == 0 {
			r.cfg.Logger.Info("upstream drained cleanly", "upstream", up.Name)
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	closed := up.closeAllWS()
	r.cfg.Logger.Warn("upstream drain timeout reached; closed remaining websocket sessions",
		"upstream", up.Name, "closed_ws", closed)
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

		up.activeHTTP.Add(1)
		defer up.activeHTTP.Add(-1)

		// Cancel in-flight HTTP proxy requests when WaitDrain force-closes after timeout.
		proxyCtx, cancel := context.WithCancel(req.Context())
		defer cancel()
		stopCancel := context.AfterFunc(r.drainCtx, cancel)
		defer stopCancel()

		up.proxy.ServeHTTP(w, req.WithContext(proxyCtx))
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

// BeginDrain marks the relay not-ready so load balancers stop routing new traffic.
func (r *Relay) BeginDrain() {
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
		return tls.DialWithDialer(dialer, "tcp", addr, &tls.Config{MinVersion: tls.VersionTLS12})
	}
	return dialer.DialContext(ctx, "tcp", addr)
}

func (r *Relay) handleWebSocket(w http.ResponseWriter, req *http.Request, up *Upstream) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket hijacking not supported", http.StatusInternalServerError)
		return
	}

	dialCtx, dialCancel := context.WithCancel(req.Context())
	tc := newTrackedConn(dialCancel)

	// Register BEFORE dialling so concurrent Switch/drainUpstream always sees and
	// can terminate this in-progress connection.
	up.trackWS(tc)
	defer func() {
		tc.close()
		up.untrackWS(tc)
	}()

	// Recheck active slot after registration so a switchover that already completed
	// draining cannot miss this connection.
	if r.active.Load() != up || r.isDraining() {
		http.Error(w, "upstream switched during upgrade", http.StatusServiceUnavailable)
		return
	}

	backendConn, err := r.dialUpstream(dialCtx, up.Target)
	if err != nil {
		http.Error(w, "failed to connect to upstream", http.StatusBadGateway)
		return
	}
	if !tc.setServer(backendConn) {
		http.Error(w, "upstream drained during connect", http.StatusServiceUnavailable)
		return
	}

	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		http.Error(w, "failed to hijack connection", http.StatusInternalServerError)
		return
	}
	if !tc.setClient(clientConn) {
		return
	}

	// Rewrite Host header to match upstream target and forward original upgrade request.
	outReq := req.Clone(dialCtx)
	outReq.Host = up.Target.Host
	if err := outReq.Write(backendConn); err != nil {
		return
	}

	// Verify the upstream actually accepted the WebSocket upgrade with HTTP 101
	// Switching Protocols before opening a raw bidirectional tunnel.
	backendReader := bufio.NewReader(backendConn)
	resp, err := http.ReadResponse(backendReader, outReq)
	if err != nil {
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
		if tcp, ok := backendConn.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()

	go func() {
		defer copyWG.Done()
		if n := backendReader.Buffered(); n > 0 {
			_, _ = io.CopyN(clientConn, backendReader, int64(n))
		}
		_, _ = io.Copy(clientConn, backendConn)
		if tcp, ok := clientConn.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()

	copyWG.Wait()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
