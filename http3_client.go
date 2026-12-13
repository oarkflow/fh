package fh

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/fh/internal/http3"
)

// HTTP3ClientConfig configures a public fh HTTP/3 client with connection
// pooling, NEW_TOKEN caching, and optional HTTP/2 / HTTP/1.1 fallback.
type HTTP3ClientConfig struct {
	TLSConfig             *tls.Config
	Version               uint32
	EnableActiveMigration bool
	MaxPacketSize         int
	IdleTimeout           time.Duration
	Timeout               time.Duration
	FallbackTransport     http.RoundTripper
	EnableFallback        bool
}

// HTTP3Client executes HTTP/3 requests using a pooled QUIC/HTTP/3 client
// transport, optionally falling back to HTTP/2 or HTTP/1.1 when UDP/HTTP/3
// cannot be reached or Alt-Svc is used.
type HTTP3Client struct {
	pool     *http3.ClientPool
	fallback http.RoundTripper
	timeout  time.Duration

	mu     sync.RWMutex
	altSvc map[string]bool // host -> h3 confirmed via Alt-Svc
}

// NewHTTP3Client creates a pooled HTTP/3 client. Call Close when finished to
// release pooled QUIC connections.
func NewHTTP3Client(cfg HTTP3ClientConfig) *HTTP3Client {
	tlsCfg := cfg.TLSConfig
	if tlsCfg != nil {
		tlsCfg = tlsCfg.Clone()
	}
	var fb http.RoundTripper
	if cfg.EnableFallback {
		if cfg.FallbackTransport != nil {
			fb = cfg.FallbackTransport
		} else {
			fb = &http.Transport{
				TLSClientConfig:   tlsCfg,
				ForceAttemptHTTP2: true,
			}
		}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	pool := http3.NewClientPool(http3.ClientConfig{
		TLSConfig:             tlsCfg,
		Version:               cfg.Version,
		EnableActiveMigration: cfg.EnableActiveMigration,
		MaxPacketSize:         cfg.MaxPacketSize,
		IdleTimeout:           cfg.IdleTimeout,
	})
	return &HTTP3Client{
		pool:     pool,
		fallback: fb,
		timeout:  timeout,
		altSvc:   make(map[string]bool),
	}
}

// RoundTrip implements http.RoundTripper.
func (c *HTTP3Client) RoundTrip(req *http.Request) (*http.Response, error) {
	if c == nil || req == nil {
		return nil, http.ErrUseLastResponse
	}
	if _, hasDeadline := req.Context().Deadline(); !hasDeadline && c.timeout > 0 {
		ctx, cancel := context.WithTimeout(req.Context(), c.timeout)
		defer cancel()
		req = req.WithContext(ctx)
	}
	resp, err := c.pool.RoundTrip(req)
	if err == nil {
		return resp, nil
	}
	if c.fallback == nil || req.GetBody == nil && req.Body != nil && req.Body != http.NoBody {
		return nil, err
	}
	if req.GetBody != nil {
		body, berr := req.GetBody()
		if berr != nil {
			return nil, err
		}
		clone := req.Clone(req.Context())
		clone.Body = body
		req = clone
	}
	fbResp, fbErr := c.fallback.RoundTrip(req)
	if fbErr != nil {
		return nil, err
	}
	if alt := fbResp.Header.Get("Alt-Svc"); strings.Contains(alt, "h3=") && req.URL != nil {
		c.mu.Lock()
		c.altSvc[req.URL.Host] = true
		c.mu.Unlock()
	}
	return fbResp, nil
}

// Do executes req using RoundTrip.
func (c *HTTP3Client) Do(req *http.Request) (*http.Response, error) {
	return c.RoundTrip(req)
}

// Get issues an HTTP/3 GET request.
func (c *HTTP3Client) Get(ctx context.Context, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return c.RoundTrip(req)
}

// Post issues an HTTP/3 POST request.
func (c *HTTP3Client) Post(ctx context.Context, rawURL, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return c.RoundTrip(req)
}

// ConnectTunnel opens an RFC 9220 Extended CONNECT duplex tunnel over HTTP/3
// using the specified :protocol token (e.g. "websocket").
func (c *HTTP3Client) ConnectTunnel(ctx context.Context, rawURL, protocol string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, rawURL, body)
	if err != nil {
		return nil, err
	}
	if protocol != "" {
		req.Header.Set(":protocol", protocol)
	}
	return c.RoundTrip(req)
}

// HasAltSvc reports whether a host previously advertised h3 via Alt-Svc on
// a fallback response.
func (c *HTTP3Client) HasAltSvc(host string) bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	ok := c.altSvc[host]
	c.mu.RUnlock()
	return ok
}

// Close closes all pooled HTTP/3 connections.
func (c *HTTP3Client) Close() error {
	if c == nil || c.pool == nil {
		return nil
	}
	return c.pool.Close()
}
