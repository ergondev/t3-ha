package wsrelay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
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

// Regression test from probe 6: blue -> green -> blue inside DrainTimeout must
// cancel the stale drain on blue so new sessions on active blue are never closed.
func TestRelaySwitchBackCancelsStaleDrain(t *testing.T) {
	wsUp := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/readyz" {
				return
			}
			c, _, _ := w.(http.Hijacker).Hijack()
			_, _ = fmt.Fprint(c, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
			b := make([]byte, 1)
			_, _ = c.Read(b)
			_ = c.Close()
		}))
	}

	b, g := wsUp(), wsUp()
	defer b.Close()
	defer g.Close()

	r, err := New(Config{
		Upstreams:     map[string]string{"blue": b.URL, "green": g.URL},
		InitialActive: "blue",
		DrainTimeout:  300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(r.ProxyHandler())
	defer s.Close()

	dial := func() net.Conn {
		c, err := net.Dial("tcp", s.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprint(c, "GET /ws HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatal(err, resp)
		}
		return c
	}

	first := dial()
	defer first.Close()

	for _, n := range []string{"green", "blue"} {
		if err := r.Switch(context.Background(), n); err != nil {
			t.Fatal(err)
		}
	}

	c := dial()
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(600 * time.Millisecond))
	_, err = c.Read(make([]byte, 1))
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return
	}
	t.Fatalf("NEW session on ACTIVE %q was closed by stale drain: %v", r.Active(), err)
}

// Regression test for finding 5: MarkNotReady flips /readyz to 503 immediately
// while continuing to proxy traffic cleanly during shutdown-delay; new requests
// are rejected with 503 only after BeginDrain is called.
func TestRelayMarkNotReadyStillProxiesUntilBeginDrain(t *testing.T) {
	var ok atomic.Bool
	ok.Store(true)
	blue := newMockUpstream("blue", &ok)
	defer blue.Close()

	r, err := New(Config{
		Upstreams:     map[string]string{"blue": blue.URL},
		InitialActive: "blue",
	})
	if err != nil {
		t.Fatal(err)
	}
	proxySrv := httptest.NewServer(r.ProxyHandler())
	defer proxySrv.Close()
	probeSrv := httptest.NewServer(r.ProbeHandler())
	defer probeSrv.Close()

	// Step 1: MarkNotReady -> /readyz is 503, but HTTP & WS proxy requests still succeed.
	r.MarkNotReady()
	pr, err := http.Get(probeSrv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	pr.Body.Close()
	if pr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after MarkNotReady = %d, want 503", pr.StatusCode)
	}

	resp, err := http.Get(proxySrv.URL + "/during-shutdown-delay")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "blue" {
		t.Fatalf("request during shutdown-delay = %d %q, want 200 blue", resp.StatusCode, string(body))
	}

	// Step 2: BeginDrain -> new proxy requests are now rejected with 503.
	r.BeginDrain()
	resp2, err := http.Get(proxySrv.URL + "/after-begin-drain")
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("request after BeginDrain = %d, want 503", resp2.StatusCode)
	}
}

// Regression test for finding 4: auto-failover probes /leaderz on separate probe URLs,
// switches to whichever upstream is leader, fails /readyz (503) when no upstream is
// leader, and preserves manual POST /switch compatibility.
func TestRelayAutoFailoverFollowsLeaderzAndFailsReadyzWhenNoLeader(t *testing.T) {
	var blueLeader, greenLeader atomic.Bool
	blueLeader.Store(false)
	greenLeader.Store(true)

	newLeaderProbe := func(isLeader *atomic.Bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/leaderz" && isLeader.Load() {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
	}

	var dummy atomic.Bool
	blueApp := newMockUpstream("blue", &dummy)
	defer blueApp.Close()
	greenApp := newMockUpstream("green", &dummy)
	defer greenApp.Close()
	blueProbe := newLeaderProbe(&blueLeader)
	defer blueProbe.Close()
	greenProbe := newLeaderProbe(&greenLeader)
	defer greenProbe.Close()

	r, err := New(Config{
		Upstreams: map[string]string{
			"blue":  blueApp.URL,
			"green": greenApp.URL,
		},
		ProbeURLs: map[string]string{
			"blue":  blueProbe.URL,
			"green": greenProbe.URL,
		},
		InitialActive:    "blue",
		AutoFailover:     true,
		LeaderProbePath:  "/leaderz",
		FailoverInterval: 30 * time.Millisecond,
		ProbeTimeout:     500 * time.Millisecond,
		DrainTimeout:     200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	proxySrv := httptest.NewServer(r.ProxyHandler())
	defer proxySrv.Close()
	probeSrv := httptest.NewServer(r.ProbeHandler())
	defer probeSrv.Close()

	// Before first reconcile, auto-failover relay is not yet ready.
	if r.Ready() {
		t.Fatal("expected Ready() == false before initial leader probe")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.RunAutoFailover(ctx)

	waitCond := func(cond func() bool, msg string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal(msg)
	}

	// Green is leader -> relay must auto-switch from initial blue to green and report /readyz 200.
	waitCond(func() bool { return r.Active() == "green" && r.Ready() }, "relay did not auto-failover to green")
	resp, err := http.Get(proxySrv.URL + "/ping")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "green" {
		t.Fatalf("proxied body = %q, want green", string(body))
	}

	// Failover: green loses leadership, blue becomes leader -> relay follows to blue.
	greenLeader.Store(false)
	blueLeader.Store(true)
	waitCond(func() bool { return r.Active() == "blue" && r.Ready() }, "relay did not auto-failover to blue")

	// Manual switch when both are healthy sticks on the chosen target.
	greenLeader.Store(true)
	if err := r.Switch(context.Background(), "green"); err != nil {
		t.Fatalf("manual Switch to green: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if r.Active() != "green" {
		t.Fatalf("expected manual Switch target green to stick while healthy, got %q", r.Active())
	}

	// No upstream is leader -> /readyz MUST return 503.
	blueLeader.Store(false)
	greenLeader.Store(false)
	waitCond(func() bool { return !r.Ready() }, "relay stayed ready when no upstream was leader")
	pr, err := http.Get(probeSrv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	pr.Body.Close()
	if pr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with no leader = %d, want 503", pr.StatusCode)
	}
}

func TestTLSConnImplementsCloseWrite(t *testing.T) {
	var conn net.Conn = (*tls.Conn)(nil)
	if _, ok := conn.(interface{ CloseWrite() error }); !ok {
		t.Fatal("expected *tls.Conn to satisfy CloseWrite() error interface")
	}
}

// Regression test for B1: during a clean leader shutdown/handoff where leader A
// shuts down and leader B acquires /leaderz 1.5s later, concurrent HTTP (GET and
// POST with body) and WebSocket clients experience zero 502/503 errors.
func TestRelayZeroDowntimeLeaderHandoff(t *testing.T) {
	var blueLeader, greenLeader atomic.Bool
	blueLeader.Store(true)
	greenLeader.Store(false)

	newLeaderProbe := func(isLeader *atomic.Bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/leaderz" && isLeader.Load() {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
	}

	newEchoApp := func(label string, active *atomic.Bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !active.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "standby")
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
			if r.Method == http.MethodPost {
				body, _ := io.ReadAll(r.Body)
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, label+":"+string(body))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, label)
		}))
	}

	blueApp := newEchoApp("blue", &blueLeader)
	defer blueApp.Close()
	greenApp := newEchoApp("green", &greenLeader)
	defer greenApp.Close()
	blueProbe := newLeaderProbe(&blueLeader)
	defer blueProbe.Close()
	greenProbe := newLeaderProbe(&greenLeader)
	defer greenProbe.Close()

	relay, err := New(Config{
		Upstreams: map[string]string{
			"blue":  blueApp.URL,
			"green": greenApp.URL,
		},
		ProbeURLs: map[string]string{
			"blue":  blueProbe.URL,
			"green": greenProbe.URL,
		},
		InitialActive:        "blue",
		AutoFailover:         true,
		LeaderProbePath:      "/leaderz",
		FailoverInterval:     1 * time.Second,
		FailoverRetryTimeout: 5 * time.Second,
		ProbeTimeout:         500 * time.Millisecond,
		DrainTimeout:         500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	proxySrv := httptest.NewServer(relay.ProxyHandler())
	defer proxySrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go relay.RunAutoFailover(ctx)

	// Wait for initial leader reconciliation on blue.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if relay.Active() == "blue" && relay.Ready() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if relay.Active() != "blue" || !relay.Ready() {
		t.Fatalf("relay did not become ready on blue: active=%q ready=%v", relay.Active(), relay.Ready())
	}

	var (
		stopTraffic atomic.Bool
		httpOK      atomic.Int64
		postOK      atomic.Int64
		wsOK        atomic.Int64
		sawGreen    atomic.Bool
		errMu       sync.Mutex
		errs        []string
	)
	recordErr := func(msg string) {
		errMu.Lock()
		errs = append(errs, msg)
		errMu.Unlock()
	}

	httpClient := &http.Client{Timeout: 8 * time.Second}
	var wg sync.WaitGroup

	// 2 concurrent HTTP GET workers.
	for i := range 2 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stopTraffic.Load() {
				resp, err := httpClient.Get(fmt.Sprintf("%s/get/%d", proxySrv.URL, id))
				if err != nil {
					recordErr(fmt.Sprintf("GET worker %d err: %v", id, err))
					return
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					recordErr(fmt.Sprintf("GET worker %d status=%d body=%q", id, resp.StatusCode, string(body)))
					return
				}
				if string(body) == "green" {
					sawGreen.Store(true)
				}
				httpOK.Add(1)
				time.Sleep(25 * time.Millisecond)
			}
		}(i)
	}

	// 1 concurrent HTTP POST worker with non-empty body (exercises buffered retry on dial failure).
	wg.Add(1)
	go func() {
		defer wg.Done()
		seq := 0
		for !stopTraffic.Load() {
			seq++
			payload := fmt.Sprintf("payload-%d", seq)
			resp, err := httpClient.Post(proxySrv.URL+"/post", "text/plain", strings.NewReader(payload))
			if err != nil {
				recordErr(fmt.Sprintf("POST seq %d err: %v", seq, err))
				return
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				recordErr(fmt.Sprintf("POST seq %d status=%d body=%q", seq, resp.StatusCode, string(body)))
				return
			}
			if string(body) != "blue:"+payload && string(body) != "green:"+payload {
				recordErr(fmt.Sprintf("POST seq %d unexpected body=%q", seq, string(body)))
				return
			}
			if strings.HasPrefix(string(body), "green:") {
				sawGreen.Store(true)
			}
			postOK.Add(1)
			time.Sleep(35 * time.Millisecond)
		}
	}()

	// 2 concurrent WebSocket upgrade workers.
	for i := range 2 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			addr := strings.TrimPrefix(proxySrv.URL, "http://")
			for !stopTraffic.Load() {
				conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
				if err != nil {
					recordErr(fmt.Sprintf("WS worker %d dial err: %v", id, err))
					return
				}
				_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
				_, err = io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: "+addr+"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
				if err != nil {
					conn.Close()
					recordErr(fmt.Sprintf("WS worker %d write upgrade err: %v", id, err))
					return
				}
				br := bufio.NewReader(conn)
				resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
				if err != nil {
					conn.Close()
					recordErr(fmt.Sprintf("WS worker %d read upgrade err: %v", id, err))
					return
				}
				if resp.StatusCode != http.StatusSwitchingProtocols {
					conn.Close()
					recordErr(fmt.Sprintf("WS worker %d status=%d, want 101", id, resp.StatusCode))
					return
				}
				backend := resp.Header.Get("X-Backend")
				if backend == "green" {
					sawGreen.Store(true)
				}
				_, _ = io.WriteString(conn, "ping")
				echo := make([]byte, 4)
				if _, err := io.ReadFull(br, echo); err != nil {
					conn.Close()
					recordErr(fmt.Sprintf("WS worker %d echo err: %v", id, err))
					return
				}
				conn.Close()
				if string(echo) != "ping" {
					recordErr(fmt.Sprintf("WS worker %d echo=%q, want ping", id, string(echo)))
					return
				}
				wsOK.Add(1)
				time.Sleep(40 * time.Millisecond)
			}
		}(i)
	}

	// Let steady-state traffic flow to blue briefly.
	time.Sleep(150 * time.Millisecond)

	// Simulate leader A (blue) stepping down and shutting down cleanly.
	blueLeader.Store(false)
	blueApp.Close()
	blueProbe.Close()

	// 1.5s handoff gap while standby (green) acquires the Lease and /leaderz flips 200.
	time.Sleep(1500 * time.Millisecond)
	greenLeader.Store(true)

	// Wait for traffic to flow through green after handoff.
	handoffDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(handoffDeadline) {
		if relay.Active() == "green" && sawGreen.Load() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)

	stopTraffic.Store(true)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("expected 0 errors during leader handoff, got %d; first=%s", len(errs), errs[0])
	}
	if relay.Active() != "green" {
		t.Fatalf("active after handoff = %q, want green", relay.Active())
	}
	if !sawGreen.Load() {
		t.Fatalf("no client observed traffic served by green after handoff")
	}
	if httpOK.Load() == 0 || postOK.Load() == 0 || wsOK.Load() == 0 {
		t.Fatalf("insufficient traffic exercised: httpOK=%d postOK=%d wsOK=%d", httpOK.Load(), postOK.Load(), wsOK.Load())
	}
}
