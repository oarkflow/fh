package fh

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTP3ConfigAndOptions(t *testing.T) {
	app := New(
		WithEnableHTTP3(true),
		WithHTTP3IdleTimeout(45*time.Second),
		WithHTTP3Options(HTTP3Options{
			MaxConnections: 512,
			RequireRetry:   true,
		}),
	)
	if !app.cfg.EnableHTTP3 {
		t.Fatal("expected EnableHTTP3=true")
	}
	if app.cfg.HTTP3IdleTimeout != 45*time.Second {
		t.Fatalf("expected HTTP3IdleTimeout=45s, got %v", app.cfg.HTTP3IdleTimeout)
	}
	if app.cfg.HTTP3.MaxConnections != 512 || !app.cfg.HTTP3.RequireRetry {
		t.Fatalf("unexpected HTTP3Options: %+v", app.cfg.HTTP3)
	}
}

func TestHTTP3HandlerAndAltSvcMiddleware(t *testing.T) {
	app := New()
	app.Use(AltSvcMiddleware("8443", 3600))
	app.Post("/echo", func(c Ctx) error {
		c.Set("X-Proto", c.Method())
		return c.SendString("hello:" + string(c.Body()))
	})

	h := app.HTTP3Handler()
	req := httptest.NewRequest(http.MethodPost, "/echo", strings.NewReader("world"))
	req.Proto = "HTTP/3.0"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.String() != "hello:world" {
		t.Fatalf("unexpected body: %q", rec.Body.String())
	}
	if got := rec.Header().Get("Alt-Svc"); got != `h3=":8443"; ma=3600` {
		t.Fatalf("unexpected Alt-Svc header: %q", got)
	}
	if got := rec.Header().Get("X-Proto"); got != "POST" {
		t.Fatalf("unexpected X-Proto header: %q", got)
	}
}

func TestHTTP3StatsStreamTunnelAndClientFallback(t *testing.T) {
	app := New(WithEnableHTTP3(true), WithHTTP3Options(HTTP3Options{
		EnableConnectProtocol: true,
	}))
	if !app.cfg.HTTP3.EnableConnectProtocol {
		t.Fatal("expected EnableConnectProtocol=true")
	}
	app.Get("/stats", app.HTTP3StatsHandler())
	app.Get("/stream", func(c Ctx) error {
		return HTTP3Stream(c, http.StatusOK, "text/event-stream", func(w io.Writer, flush func()) error {
			_, _ = io.WriteString(w, "data: chunk-1\n\n")
			flush()
			_, _ = io.WriteString(w, "data: chunk-2\n\n")
			flush()
			return nil
		})
	})
	app.Connect("/tunnel", func(c Ctx) error {
		return HTTP3Tunnel(c, func(protocol string, body io.Reader, w io.Writer, flush func()) error {
			in, _ := io.ReadAll(body)
			_, _ = io.WriteString(w, protocol+":"+string(in))
			flush()
			return nil
		})
	})

	h := app.HTTP3Handler()
	// 1. Stats handler.
	recStats := httptest.NewRecorder()
	h.ServeHTTP(recStats, httptest.NewRequest(http.MethodGet, "/stats", nil))
	if recStats.Code != http.StatusOK || !strings.Contains(recStats.Body.String(), `"active_connections":0`) {
		t.Fatalf("unexpected stats response: code=%d body=%q", recStats.Code, recStats.Body.String())
	}

	// 2. Streaming handler.
	recStream := httptest.NewRecorder()
	h.ServeHTTP(recStream, httptest.NewRequest(http.MethodGet, "/stream", nil))
	if recStream.Code != http.StatusOK || !strings.Contains(recStream.Body.String(), "data: chunk-2") {
		t.Fatalf("unexpected stream response: code=%d body=%q", recStream.Code, recStream.Body.String())
	}

	// 3. Extended CONNECT tunnel handler.
	reqTunnel := httptest.NewRequest(http.MethodConnect, "/tunnel", strings.NewReader("hello"))
	reqTunnel.Header.Set(":protocol", "websocket")
	recTunnel := httptest.NewRecorder()
	h.ServeHTTP(recTunnel, reqTunnel)
	if recTunnel.Code != http.StatusOK || recTunnel.Body.String() != "websocket:hello" {
		t.Fatalf("unexpected tunnel response: code=%d body=%q", recTunnel.Code, recTunnel.Body.String())
	}

	// 4. HTTP3Client fallback + Alt-Svc discovery.
	fb := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("fallback-ok")),
		}
		resp.Header.Set("Alt-Svc", `h3=":8443"; ma=3600`)
		return resp, nil
	})
	client := NewHTTP3Client(HTTP3ClientConfig{
		Timeout:           150 * time.Millisecond,
		EnableFallback:    true,
		FallbackTransport: fb,
	})
	defer client.Close()
	resp, err := client.Get(context.Background(), "https://127.0.0.1:1/test")
	if err != nil {
		t.Fatalf("HTTP3Client fallback failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "fallback-ok" || !client.HasAltSvc("127.0.0.1:1") {
		t.Fatalf("unexpected fallback body=%q altSvc=%v", string(body), client.HasAltSvc("127.0.0.1:1"))
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
