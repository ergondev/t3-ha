package k8sclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	defaultServiceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	defaultTimeout           = 15 * time.Second
	maxErrorBodyBytes        = 4096
)

var (
	// ErrNotFound indicates HTTP 404 from the Kubernetes API server.
	ErrNotFound = errors.New("kubernetes resource not found")
	// ErrConflict indicates HTTP 409 from the Kubernetes API server.
	ErrConflict = errors.New("kubernetes resource conflict")
)

// Config configures a lightweight Kubernetes REST API client.
type Config struct {
	BaseURL         string
	BearerToken     string
	BearerTokenFile string
	HTTPClient      *http.Client
}

// Client sends JSON requests to a Kubernetes API server.
type Client struct {
	baseURL         string
	bearerToken     string
	bearerTokenFile string
	httpClient      *http.Client
}

// StatusError captures a non-2xx Kubernetes API response.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("kubernetes api status %d", e.Code)
	}
	return fmt.Sprintf("kubernetes api status %d: %s", e.Code, e.Message)
}

func (e *StatusError) Unwrap() error {
	switch e.Code {
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusConflict:
		return ErrConflict
	default:
		return nil
	}
}

// New creates a Client from explicit configuration.
func New(cfg Config) (*Client, error) {
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		return nil, errors.New("k8sclient: BaseURL is required")
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: defaultTimeout}
	}
	return &Client{
		baseURL:         base,
		bearerToken:     cfg.BearerToken,
		bearerTokenFile: cfg.BearerTokenFile,
		httpClient:      hc,
	}, nil
}

// NewInCluster creates a Client using the pod's mounted ServiceAccount credentials.
func NewInCluster() (*Client, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("k8sclient: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be set")
	}
	return newFromServiceAccountDir(fmt.Sprintf("https://%s:%s", host, port), defaultServiceAccountDir)
}

func newFromServiceAccountDir(baseURL, saDir string) (*Client, error) {
	tokenPath := saDir + "/token"
	if _, err := os.ReadFile(tokenPath); err != nil {
		return nil, fmt.Errorf("k8sclient: read service account token: %w", err)
	}
	caBytes, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("k8sclient: read service account ca.crt: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("k8sclient: failed to parse service account ca.crt")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}
	return New(Config{
		BaseURL:         baseURL,
		BearerTokenFile: tokenPath,
		HTTPClient: &http.Client{
			Timeout:   defaultTimeout,
			Transport: transport,
		},
	})
}

func (c *Client) resolveBearerToken() (string, error) {
	if c.bearerTokenFile != "" {
		data, err := os.ReadFile(c.bearerTokenFile)
		if err != nil {
			return "", fmt.Errorf("k8sclient: read bearer token file: %w", err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	return c.bearerToken, nil
}

// DoJSON performs an HTTP request against the Kubernetes API server, marshalling
// reqBody (if non-nil) and unmarshalling the JSON response into respBody (if non-nil).
func (c *Client) DoJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("k8sclient: marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	fullURL := c.baseURL + "/" + strings.TrimLeft(path, "/")
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return fmt.Errorf("k8sclient: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	token, err := c.resolveBearerToken()
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("k8sclient: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msgBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return &StatusError{
			Code:    resp.StatusCode,
			Message: strings.TrimSpace(string(msgBytes)),
		}
	}

	if respBody == nil || resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(respBody); err != nil {
		return fmt.Errorf("k8sclient: decode response: %w", err)
	}
	return nil
}

// ReadNamespaceFile reads the pod's mounted ServiceAccount namespace if present.
func ReadNamespaceFile() (string, error) {
	data, err := os.ReadFile(defaultServiceAccountDir + "/namespace")
	if err != nil {
		return "", err
	}
	ns := strings.TrimSpace(string(data))
	if ns == "" {
		return "", errors.New("k8sclient: empty service account namespace file")
	}
	return ns, nil
}
