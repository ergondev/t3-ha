package wsrelay

import (
	"bufio"
	"context"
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
	client net.Conn
	server net.Conn
	once   sync.Once
}

func (tc *trackedConn) close() {
	tc.once.Do(func() {
		_ = tc.client.Close()
		_ = tc.server.Close()
	})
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
	draining   atomic.Bool
	wg         sync.WaitGroup
	switchMu   sync.Mutex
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
		cfg.ShutdownTimeout = 20 * time.Second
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

	r := &Relay{
		cfg:        cfg,
		upstreams:  ups,
		httpClient: hc,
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

// Ready reports whether the relay is accepting new traffic.
func (r *Relay) Ready() bool {
	return !r.draining.Load() && r.active.Load() != nil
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

	if r.draining.Load() {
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

// ProxyHandler routes HTTP and WebSocket upgrade requests to the active upstream.
func (r *Relay) ProxyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if r.draining.Load() {
			http.Error(w, "relay is draining", http.StatusServiceUnavailable)
			return
		}
		up := r.active.Load()
		if up == nil {
			http.Error(w, "no active upstream", http.StatusServiceUnavailable)
			return
		}

		if isWebSocketUpgrade(req) {
			r.handleWebSocket(w, req, up)
			return
		}

		up.activeHTTP.Add(1)
		r.wg.Add(1)
		defer func() {
			up.activeHTTP.Add(-1)
			r.wg.Done()
		}()
		up.proxy.ServeHTTP(w, req)
	})
}

// AdminHandler exposes /healthz, /readyz, /status, and POST /switch.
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
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, r.Status())
	})
	mux.HandleFunc("POST /switch", func(w http.ResponseWriter, req *http.Request) {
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
	r.draining.Store(true)
}

// WaitDrain waits for all active HTTP and WebSocket sessions to finish, or closes
// remaining WebSocket tunnels when timeout expires.
func (r *Relay) WaitDrain(timeout time.Duration) {
	r.BeginDrain()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		for _, up := range r.upstreams {
			up.closeAllWS()
		}
		<-done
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

	backendConn, err := r.dialUpstream(req.Context(), up.Target)
	if err != nil {
		http.Error(w, "failed to connect to upstream", http.StatusBadGateway)
		return
	}

	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		_ = backendConn.Close()
		http.Error(w, "failed to hijack connection", http.StatusInternalServerError)
		return
	}

	tc := &trackedConn{client: clientConn, server: backendConn}
	up.trackWS(tc)
	r.wg.Add(1)
	defer func() {
		tc.close()
		up.untrackWS(tc)
		r.wg.Done()
	}()

	// Rewrite Host header to match upstream target and forward original upgrade request.
	outReq := req.Clone(req.Context())
	outReq.Host = up.Target.Host
	if err := outReq.Write(backendConn); err != nil {
		return
	}

	// Relay any bytes already buffered from the client, then pipe bidirectionally.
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
		backendReader := bufio.NewReader(backendConn)
		_, _ = io.Copy(clientConn, backendReader)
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
