package wsrelay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newMockUpstream(label string, ready *atomic.Bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			if ready.Load() {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ready")
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "not ready")
			}
			return
		}
		if isWebSocketUpgrade(r) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "no hijack", http.StatusInternalServerError)
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = buf.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Backend: " + label + "\r\n\r\n")
			_ = buf.Flush()
			_, _ = io.Copy(conn, buf)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, label)
	}))
}

func dialUpgrade(t *testing.T, relayURL string) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	addr := strings.TrimPrefix(relayURL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial relay: %v", err)
	}
	_, err = io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: "+addr+"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	if err != nil {
		conn.Close()
		t.Fatalf("write upgrade: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		conn.Close()
		t.Fatalf("read upgrade response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		conn.Close()
		t.Fatalf("upgrade status = %d, want 101", resp.StatusCode)
	}
	return conn, br, resp.Header.Get("X-Backend")
}

func TestRelayBlueGreenSwitchoverAndDrain(t *testing.T) {
	var blueReady, greenReady atomic.Bool
	blueReady.Store(true)
	greenReady.Store(false)

	blue := newMockUpstream("blue", &blueReady)
	defer blue.Close()
	green := newMockUpstream("green", &greenReady)
	defer green.Close()

	relay, err := New(Config{
		Upstreams: map[string]string{
			"blue":  blue.URL,
			"green": green.URL,
		},
		InitialActive: "blue",
		ProbeTimeout:  1 * time.Second,
		DrainTimeout:  300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	proxySrv := httptest.NewServer(relay.ProxyHandler())
	defer proxySrv.Close()
	adminSrv := httptest.NewServer(relay.AdminHandler())
	defer adminSrv.Close()
	probeSrv := httptest.NewServer(relay.ProbeHandler())
	defer probeSrv.Close()

	// HTTP routes to blue initially.
	resp, err := http.Get(proxySrv.URL + "/hello")
	if err != nil {
		t.Fatalf("GET /hello: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "blue" {
		t.Fatalf("got %q, want blue", string(body))
	}

	// Switch to unhealthy green must fail and stay on blue.
	swResp, err := http.Post(adminSrv.URL+"/switch", "application/json", bytes.NewBufferString(`{"target":"green"}`))
	if err != nil {
		t.Fatalf("POST /switch: %v", err)
	}
	swResp.Body.Close()
	if swResp.StatusCode != http.StatusConflict {
		t.Fatalf("switch to unhealthy green status = %d, want 409", swResp.StatusCode)
	}
	if relay.Active() != "blue" {
		t.Fatalf("active = %q, want blue", relay.Active())
	}

	// Open persistent WebSocket session on blue before switchover.
	wsBlue, brBlue, backend := dialUpgrade(t, proxySrv.URL)
	defer wsBlue.Close()
	if backend != "blue" {
		t.Fatalf("ws backend = %q, want blue", backend)
	}

	// Mark green ready and switch over.
	greenReady.Store(true)
	if err := relay.Switch(context.Background(), "green"); err != nil {
		t.Fatalf("Switch to green: %v", err)
	}
	if relay.Active() != "green" {
		t.Fatalf("active = %q, want green", relay.Active())
	}

	// Existing blue WebSocket session remains usable before drain timeout.
	_, _ = io.WriteString(wsBlue, "ping")
	buf := make([]byte, 4)
	if _, err := io.ReadFull(brBlue, buf); err != nil {
		t.Fatalf("blue ws echo failed: %v", err)
	}
	if string(buf) != "ping" {
		t.Fatalf("blue ws echo = %q, want ping", string(buf))
	}

	// New WebSocket session routes to green.
	wsGreen, brGreen, greenBackend := dialUpgrade(t, proxySrv.URL)
	defer wsGreen.Close()
	if greenBackend != "green" {
		t.Fatalf("new ws backend = %q, want green", greenBackend)
	}
	_, _ = io.WriteString(wsGreen, "pong")
	if _, err := io.ReadFull(brGreen, buf); err != nil {
		t.Fatalf("green ws echo failed: %v", err)
	}
	if string(buf) != "pong" {
		t.Fatalf("green ws echo = %q, want pong", string(buf))
	}

	// Verify /status reports JSON with active=green.
	stResp, err := http.Get(adminSrv.URL + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	var st Status
	_ = json.NewDecoder(stResp.Body).Decode(&st)
	stResp.Body.Close()
	if st.Active != "green" || !st.Ready {
		t.Fatalf("unexpected status: %+v", st)
	}

	// Drain closes lingering blue session after DrainTimeout while green stays open.
	time.Sleep(450 * time.Millisecond)
	if relay.Status().Upstreams["blue"].ActiveWS != 0 {
		t.Errorf("expected blue activeWs drained to 0, got %d", relay.Status().Upstreams["blue"].ActiveWS)
	}

	// Shutdown marks probe /readyz 503 and drains cleanly.
	relay.WaitDrain(500 * time.Millisecond)
	rResp, err := http.Get(probeSrv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after drain = %d, want 503", rResp.StatusCode)
	}
}

func TestRelayAdminTokenAuthAndProbeIsolation(t *testing.T) {
	var ready atomic.Bool
	ready.Store(true)
	blue := newMockUpstream("blue", &ready)
	defer blue.Close()
	green := newMockUpstream("green", &ready)
	defer green.Close()

	relay, err := New(Config{
		Upstreams:     map[string]string{"blue": blue.URL, "green": green.URL},
		InitialActive: "blue",
		AdminToken:    "super-secret-token",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	probeSrv := httptest.NewServer(relay.ProbeHandler())
	defer probeSrv.Close()
	adminSrv := httptest.NewServer(relay.AdminHandler())
	defer adminSrv.Close()

	// Probe listener must NOT expose /status or /switch.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/status"},
		{http.MethodPost, "/switch"},
	} {
		req, _ := http.NewRequest(tc.method, probeSrv.URL+tc.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("probe %s %s: %v", tc.method, tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("probe %s %s = %d, want 404", tc.method, tc.path, resp.StatusCode)
		}
	}

	// Admin listener rejects missing or wrong token.
	resp, err := http.Get(adminSrv.URL + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /status = %d, want 401", resp.StatusCode)
	}

	// Admin listener accepts valid Bearer token.
	req, _ := http.NewRequest(http.MethodPost, adminSrv.URL+"/switch", bytes.NewBufferString(`{"target":"green"}`))
	req.Header.Set("Authorization", "Bearer super-secret-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("authenticated POST /switch: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("authenticated POST /switch = %d, want 200", resp.StatusCode)
	}
	if relay.Active() != "green" {
		t.Fatalf("active = %q, want green", relay.Active())
	}
}

type slowHijackWriter struct {
	http.ResponseWriter
	in   chan struct{}
	gate chan struct{}
}

func (s slowHijackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	close(s.in)
	<-s.gate
	return s.ResponseWriter.(http.Hijacker).Hijack()
}

func TestRelaySwitchDialRaceDrainsInProgressWS(t *testing.T) {
	var ok atomic.Bool
	ok.Store(true)
	blue := newMockUpstream("blue", &ok)
	defer blue.Close()
	green := newMockUpstream("green", &ok)
	defer green.Close()

	relay, err := New(Config{
		Upstreams:     map[string]string{"blue": blue.URL, "green": green.URL},
		InitialActive: "blue",
		DrainTimeout:  150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	in, gate := make(chan struct{}), make(chan struct{})
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		relay.ProxyHandler().ServeHTTP(slowHijackWriter{w, in, gate}, r)
	}))
	defer proxySrv.Close()

	go func() {
		<-in
		_ = relay.Switch(context.Background(), "green")
		time.Sleep(50 * time.Millisecond)
		close(gate)
	}()

	conn, _, _ := dialUpgrade(t, proxySrv.URL)
	defer conn.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if relay.Status().Upstreams["blue"].ActiveWS == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("leaked in-progress WS on blue after switchover drain: activeWS=%d", relay.Status().Upstreams["blue"].ActiveWS)
}

func TestRelayWaitDrainBoundedWithStreamingHTTPAndConcurrentRequests(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	started := make(chan struct{}, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()

	relay, err := New(Config{
		Upstreams:     map[string]string{"blue": upstream.URL},
		InitialActive: "blue",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(relay.ProxyHandler())
	defer proxySrv.Close()

	// Start a streaming HTTP request plus concurrent requests to exercise WaitDrain race safety.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := http.Get(proxySrv.URL + "/stream")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	<-started

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Get(proxySrv.URL + "/concurrent")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		}()
	}

	start := time.Now()
	relay.WaitDrain(150 * time.Millisecond)
	elapsed := time.Since(start)
	if elapsed > 600*time.Millisecond {
		t.Fatalf("WaitDrain(150ms) took %v with streaming HTTP request; must stay strictly bounded", elapsed)
	}
}

func TestRelayRejectsNon101WebSocketTunnel(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "saw:"+r.URL.Path)
	}))
	defer upstream.Close()

	relay, err := New(Config{
		Upstreams:     map[string]string{"blue": upstream.URL},
		InitialActive: "blue",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(relay.ProxyHandler())
	defer proxySrv.Close()

	conn, err := net.DialTimeout("tcp", proxySrv.Listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()

	br := bufio.NewReader(conn)
	_, _ = io.WriteString(conn, "GET /first HTTP/1.1\r\nHost: example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	r1, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read first response: %v", err)
	}
	body1, _ := io.ReadAll(r1.Body)
	r1.Body.Close()
	if r1.StatusCode != http.StatusOK || string(body1) != "saw:/first" {
		t.Fatalf("first response = %d %q, want 200 saw:/first", r1.StatusCode, string(body1))
	}

	// Attempting a second raw request on the same connection MUST fail (no tunnel opened).
	_, _ = io.WriteString(conn, "GET /smuggled HTTP/1.1\r\nHost: example\r\n\r\n")
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	r2, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err == nil {
		b2, _ := io.ReadAll(r2.Body)
		r2.Body.Close()
		t.Fatalf("second request smuggled through non-101 tunnel: %d %q", r2.StatusCode, string(b2))
	}

	time.Sleep(50 * time.Millisecond)
	if got := relay.Status().Upstreams["blue"].ActiveWS; got != 0 {
		t.Fatalf("expected ActiveWS == 0 after non-101 rejection, got %d", got)
	}
}
