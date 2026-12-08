package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	_ "embed"
	"encoding/pem"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/oarkflow/fh"
)

//go:embed index.html
var dashboardHTML string

func main() {
	addr := flag.String("addr", "127.0.0.1:8443", "TLS listen address (serves HTTP/1.1, HTTP/2, and HTTP/3)")
	httpAddr := flag.String("http", "", "optional cleartext HTTP/1.1 listen address (e.g. 127.0.0.1:8080)")
	retry := flag.Bool("retry", false, "require stateless QUIC Retry address validation")
	migration := flag.Bool("migration", false, "enable PATH_CHALLENGE-validated QUIC connection migration")
	flag.Parse()

	dir, err := os.MkdirTemp("", "fh-http3-example-*")
	if err != nil {
		log.Fatalf("create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := writeSelfSignedPEM(certFile, keyFile); err != nil {
		log.Fatalf("generate self-signed cert: %v", err)
	}

	// Single fh.App serving HTTP/1.1, HTTP/2, and HTTP/3 on the same address.
	app := fh.New(
		fh.WithEnableHTTP3(true),
		fh.WithHTTP3IdleTimeout(30*time.Second),
		fh.WithHTTP2IdleTimeout(120*time.Second),
		fh.WithHTTP3Options(fh.HTTP3Options{
			RequireRetry:          *retry,
			EnableActiveMigration: *migration,
			MaxConnections:        1024,
			MaxConcurrentRequests: 128,
		}),
	)

	// Advertise HTTP/3 on HTTP/1.1 and HTTP/2 responses via Alt-Svc.
	if _, port, err := net.SplitHostPort(*addr); err == nil {
		app.Use(fh.AltSvcMiddleware(port, 86400))
	}

	// Request timing + protocol header middleware.
	app.Use(func(c fh.Ctx) error {
		start := time.Now()
		err := c.Next()
		c.Set("X-Response-Time", time.Since(start).String())
		c.Set("X-Served-Protocol", c.Protocol())
		return err
	})

	// 1. Browser HTML/CSS/JS dashboard & JSON overview.
	app.Get("/", func(c fh.Ctx) error {
		c.Set("Content-Type", "text/html; charset=utf-8")
		return c.SendString(dashboardHTML)
	})
	app.Get("/api/overview", func(c fh.Ctx) error {
		return c.JSON(fh.Map{
			"service":  "fh single-server HTTP/1.1 + HTTP/2 + HTTP/3",
			"protocol": c.Protocol(),
			"path":     c.Path(),
			"routes": []string{
				"GET  /",
				"GET  /api/overview",
				"GET  /health",
				"GET  /users/:id?verbose=true",
				"POST /echo",
				"GET  /cookies",
				"GET  /api/v1/info",
				"POST /api/v1/items",
			},
		})
	})

	// 2. Health check.
	app.Get("/health", func(c fh.Ctx) error {
		return c.JSON(fh.Map{
			"status":   "ok",
			"protocol": c.Protocol(),
			"time":     time.Now().UTC().Format(time.RFC3339),
		})
	})

	// 3. Route & query parameters.
	app.Get("/users/:id", func(c fh.Ctx) error {
		id := c.Param("id")
		verbose := c.Query("verbose", "false")
		return c.JSON(fh.Map{
			"user_id":  id,
			"verbose":  verbose == "true",
			"protocol": c.Protocol(),
			"ip":       c.IP(),
		})
	})

	// 4. Echo POST body + custom headers.
	app.Post("/echo", func(c fh.Ctx) error {
		c.Set("X-Echo-Bytes", fmt.Sprintf("%d", len(c.Body())))
		return c.JSON(fh.Map{
			"protocol": c.Protocol(),
			"method":   c.Method(),
			"body":     string(c.Body()),
		})
	})

	// 5. Cookie & response header demo.
	app.Get("/cookies", func(c fh.Ctx) error {
		c.SetCookie(&fh.Cookie{
			Name:     "fh_session",
			Value:    "demo-token",
			Path:     "/",
			HttpOnly: true,
			Secure:   true,
			MaxAge:   3600,
		})
		return c.JSON(fh.Map{
			"cookie_set": "fh_session",
			"protocol":   c.Protocol(),
		})
	})

	// 6. Grouped API routes.
	api := app.Group("/api/v1")
	api.Get("/info", func(c fh.Ctx) error {
		return c.JSON(fh.Map{
			"version":  "v1",
			"protocol": c.Protocol(),
			"host":     c.Hostname(),
		})
	})
	api.Post("/items", func(c fh.Ctx) error {
		var payload map[string]any
		if err := c.BodyParser(&payload); err != nil {
			return c.Status(fh.StatusBadRequest).JSON(fh.Map{"error": "invalid JSON body"})
		}
		return c.Status(fh.StatusCreated).JSON(fh.Map{
			"created":  true,
			"protocol": c.Protocol(),
			"item":     payload,
		})
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *httpAddr != "" {
		go func() {
			log.Printf("Cleartext HTTP/1.1 listener on http://%s", *httpAddr)
			if err := app.ListenContext(ctx, *httpAddr); err != nil && ctx.Err() == nil {
				log.Printf("http listener stopped: %v", err)
			}
		}()
	}

	log.Printf("Single fh TLS server (HTTP/1.1 + HTTP/2 + HTTP/3) on https://%s (retry=%v, migration=%v)", *addr, *retry, *migration)
	log.Printf("Test with:")
	log.Printf("  curl -k --http1.1 https://%s/", *addr)
	log.Printf("  curl -k --http2   https://%s/users/42?verbose=true", *addr)
	log.Printf("  curl -k --http3   https://%s/api/v1/info", *addr)
	if err := app.ListenTLSContext(ctx, *addr, certFile, keyFile); err != nil && ctx.Err() == nil {
		log.Fatalf("server error: %v", err)
	}
}

func writeSelfSignedPEM(certFile, keyFile string) error {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		return err
	}
	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return err
	}
	certOut, err := os.Create(certFile)
	if err != nil {
		return err
	}
	defer certOut.Close()
	if err := pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		return err
	}
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return err
	}
	keyOut, err := os.Create(keyFile)
	if err != nil {
		return err
	}
	defer keyOut.Close()
	return pem.Encode(keyOut, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
}
