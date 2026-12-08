package fh

import (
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
