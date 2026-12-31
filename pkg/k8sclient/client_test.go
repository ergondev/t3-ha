package k8sclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestClientDoJSONSuccessAndAuth(t *testing.T) {
	var gotAuth, gotMethod, gotPath, gotContentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"ok": "true"})
	}))
	defer srv.Close()

	c, err := New(Config{BaseURL: srv.URL, BearerToken: "tok-123"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var out map[string]string
	err = c.DoJSON(context.Background(), http.MethodPost, "/apis/test/v1/items", map[string]string{"name": "a"}, &out)
	if err != nil {
		t.Fatalf("DoJSON: %v", err)
	}
	if gotAuth != "Bearer tok-123" {
		t.Errorf("Authorization = %q, want %q", gotAuth, "Bearer tok-123")
	}
	if gotMethod != http.MethodPost || gotPath != "/apis/test/v1/items" {
		t.Errorf("request = %s %s", gotMethod, gotPath)
	}
	if gotContentType != "application/json" {
		t.Errorf("Content-Type = %q", gotContentType)
	}
	if out["ok"] != "true" {
		t.Errorf("response = %v", out)
	}
}

func TestClientReloadsRotatedBearerTokenFile(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("token-v1\n"), 0o600); err != nil {
		t.Fatalf("write token v1: %v", err)
	}

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c, err := New(Config{BaseURL: srv.URL, BearerTokenFile: tokenPath})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.DoJSON(context.Background(), http.MethodGet, "/test", nil, nil); err != nil {
		t.Fatalf("DoJSON v1: %v", err)
	}
	if gotAuth != "Bearer token-v1" {
		t.Fatalf("first Authorization = %q, want Bearer token-v1", gotAuth)
	}

	// Simulate Kubernetes projected ServiceAccount token rotation.
	if err := os.WriteFile(tokenPath, []byte("token-v2\n"), 0o600); err != nil {
		t.Fatalf("write token v2: %v", err)
	}
	if err := c.DoJSON(context.Background(), http.MethodGet, "/test", nil, nil); err != nil {
		t.Fatalf("DoJSON v2: %v", err)
	}
	if gotAuth != "Bearer token-v2" {
		t.Fatalf("rotated Authorization = %q, want Bearer token-v2", gotAuth)
	}
}

func TestClientDoJSONStatusErrors(t *testing.T) {
	tests := []struct {
		code int
		want error
	}{
		{http.StatusNotFound, ErrNotFound},
		{http.StatusConflict, ErrConflict},
	}
	for _, tc := range tests {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "boom", tc.code)
		}))
		c, err := New(Config{BaseURL: srv.URL})
		if err != nil {
			srv.Close()
			t.Fatalf("New: %v", err)
		}
		err = c.DoJSON(context.Background(), http.MethodGet, "/test", nil, nil)
		srv.Close()
		if !errors.Is(err, tc.want) {
			t.Errorf("status %d: err = %v, want %v", tc.code, err, tc.want)
		}
	}
}

func TestNewRequiresBaseURL(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("expected error for empty BaseURL")
	}
}
