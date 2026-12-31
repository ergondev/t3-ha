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

	// Shutdown marks /readyz 503 and drains cleanly.
	relay.WaitDrain(500 * time.Millisecond)
	rResp, err := http.Get(adminSrv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after drain = %d, want 503", rResp.StatusCode)
	}
}
