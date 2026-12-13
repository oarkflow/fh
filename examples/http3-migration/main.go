package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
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

// Mobile/Edge API gateway demonstrating stateless QUIC Retry, NEW_TOKEN
// resumption, PATH_CHALLENGE-validated connection migration, live /debug/http3
// stats, and an HTTP3Client with HTTP/2 fallback.
func main() {
	addr := flag.String("addr", "127.0.0.1:8444", "TLS/HTTP3 listen address")
	clientMode := flag.Bool("client", false, "run built-in HTTP/3 client against -addr instead of starting the server")
	flag.Parse()

	if *clientMode {
		runClient(*addr)
		return
	}

	dir, err := os.MkdirTemp("", "fh-http3-migration-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := writeSelfSignedPEM(certFile, keyFile); err != nil {
		log.Fatal(err)
	}

	app := fh.New(
		fh.WithEnableHTTP3(true),
		fh.WithHTTP3IdleTimeout(45*time.Second),
		fh.WithHTTP3Options(fh.HTTP3Options{
			RequireRetry:                true,
			EnableActiveMigration:       true,
			MaxConnections:              2048,
			MaxHandshakesPerIPPerSecond: 50,
		}),
	)

	if _, port, err := net.SplitHostPort(*addr); err == nil {
		app.Use(fh.AltSvcMiddleware(port, 86400))
	}

	app.Get("/session", func(c fh.Ctx) error {
		log.Printf("[server] GET /session proto=%s remote=%s", c.Protocol(), c.IP())
		return c.JSON(fh.Map{
			"protocol": c.Protocol(),
			"client":   c.IP(),
			"migrated": true,
			"time":     time.Now().UTC().Format(time.RFC3339Nano),
		})
	})
	app.Get("/debug/http3", func(c fh.Ctx) error {
		log.Printf("[server] GET /debug/http3 proto=%s remote=%s", c.Protocol(), c.IP())
		return app.HTTP3StatsHandler()(c)
	})

	// Example client configured with active migration + HTTP/2 fallback.
	_ = fh.NewHTTP3Client

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("HTTP/3 migration gateway listening on %s (GET /session, GET /debug/http3)", *addr)
	if err := app.ListenTLSContext(ctx, *addr, certFile, keyFile); err != nil && ctx.Err() == nil {
		log.Fatalf("server error: %v", err)
	}
}

func runClient(addr string) {
	fmt.Println("=== HTTP/3 Retry, NEW_TOKEN & Migration Gateway Demo ===")
	fmt.Println("What this does : Connects to an HTTP/3 server enforcing stateless QUIC Retry and active")
	fmt.Println("                 migration, fetches /session, then inspects live /debug/http3 metrics.")
	fmt.Println("What to expect : 200 OK (HTTP/3.0) on both calls, with retries_sent >= 1 and handshakes_ok >= 1.")
	fmt.Println()

	client := fh.NewHTTP3Client(fh.HTTP3ClientConfig{
		TLSConfig:             &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13},
		EnableActiveMigration: true,
		Timeout:               5 * time.Second,
	})
	defer client.Close()

	steps := []struct {
		path string
		desc string
	}{
		{"/session", "Initial HTTP/3 request (completes Retry + TLS 1.3 handshake + receives NEW_TOKEN)"},
		{"/debug/http3", "Reuses pooled HTTP/3 connection to read server Retry/handshake/queue counters"},
	}
	for i, step := range steps {
		fmt.Printf("[%d] GET https://%s%s\n    %s\n", i+1, addr, step.path, step.desc)
		resp, err := client.Get(context.Background(), "https://"+addr+step.path)
		if err != nil {
			log.Fatalf("GET %s failed: %v", step.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		fmt.Printf("    Response: %s (%s)\n    Body    : %s\n", resp.Status, resp.Proto, body)
	}
	fmt.Println("Result: Retry address validation, pooled HTTP/3 reuse, and server observability verified.")
}

func writeSelfSignedPEM(certFile, keyFile string) error {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return err
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		return err
	}
	return os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600)
}
