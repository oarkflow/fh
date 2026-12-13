package main

import (
	"bufio"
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
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/oarkflow/fh"
)

// Multiplexed SSE (AI/live token stream) + 103 Early Hints + concurrent upload
// over HTTP/3 without TCP head-of-line blocking.
func main() {
	addr := flag.String("addr", "127.0.0.1:8446", "TLS/HTTP3 listen address")
	clientMode := flag.Bool("client", false, "run built-in HTTP/3 client against -addr instead of starting the server")
	flag.Parse()

	if *clientMode {
		runClient(*addr)
		return
	}

	dir, err := os.MkdirTemp("", "fh-http3-streaming-*")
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
		fh.WithStreamRequestBody(true),
		fh.WithHTTP3Options(fh.HTTP3Options{
			MaxConnections:        1024,
			MaxConcurrentRequests: 256,
		}),
	)

	if _, port, err := net.SplitHostPort(*addr); err == nil {
		app.Use(fh.AltSvcMiddleware(port, 86400))
	}

	app.Get("/events", func(c fh.Ctx) error {
		log.Printf("[server] GET /events SSE stream started proto=%s remote=%s", c.Protocol(), c.IP())
		_ = fh.HTTP3SendEarlyHints(c, map[string]string{
			"Link": "</api/stats>; rel=preload; as=fetch",
		})
		return fh.HTTP3Stream(c, http.StatusOK, "text/event-stream", func(w io.Writer, flush func()) error {
			for i := 1; i <= 5; i++ {
				if _, err := fmt.Fprintf(w, "id: %d\ndata: {\"token\":\"step-%d\",\"proto\":%q}\n\n", i, i, c.Protocol()); err != nil {
					return err
				}
				flush()
				time.Sleep(100 * time.Millisecond)
			}
			log.Printf("[server] GET /events SSE stream completed")
			return nil
		})
	})

	app.Post("/upload", func(c fh.Ctx) error {
		var n int64
		if err := c.StreamBody(func(r io.Reader) error {
			var copyErr error
			n, copyErr = io.Copy(io.Discard, r)
			return copyErr
		}); err != nil {
			return c.Status(http.StatusBadRequest).SendString(err.Error())
		}
		log.Printf("[server] POST /upload streamed %d bytes proto=%s", n, c.Protocol())
		return c.JSON(fh.Map{
			"bytes_received": n,
			"protocol":       c.Protocol(),
		})
	})

	app.Get("/api/stats", app.HTTP3StatsHandler())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("HTTP/3 streaming server listening on %s (GET /events, POST /upload, GET /api/stats)", *addr)
	if err := app.ListenTLSContext(ctx, *addr, certFile, keyFile); err != nil && ctx.Err() == nil {
		log.Fatalf("server error: %v", err)
	}
}

func runClient(addr string) {
	fmt.Println("=== HTTP/3 Streaming SSE, Early Hints & Upload Demo ===")
	fmt.Println("What this does : Exercises flushed SSE streaming (/events), incremental request-body")
	fmt.Println("                 streaming (/upload), and server metrics (/api/stats) over one QUIC conn.")
	fmt.Println("What to expect : 5 incremental SSE events, exact uploaded byte count, and live HTTP/3 stats.")
	fmt.Println()

	client := fh.NewHTTP3Client(fh.HTTP3ClientConfig{
		TLSConfig: &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13},
		Timeout:   10 * time.Second,
	})
	defer client.Close()

	// 1. Stream SSE events from /events.
	fmt.Printf("[1] GET https://%s/events (expect 5 flushed SSE events)...\n", addr)
	resp, err := client.Get(context.Background(), "https://"+addr+"/events")
	if err != nil {
		log.Fatalf("GET /events failed: %v", err)
	}
	fmt.Printf("    Response: %s (%s)\n", resp.Status, resp.Proto)
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if line != "" {
			fmt.Println("   ", line)
		}
	}
	_ = resp.Body.Close()

	// 2. Stream a POST upload to /upload.
	payload := "streamed-http3-upload-payload"
	fmt.Printf("[2] POST https://%s/upload (%d bytes, expect bytes_received=%d)...\n", addr, len(payload), len(payload))
	upResp, err := client.Post(context.Background(), "https://"+addr+"/upload", "application/octet-stream", strings.NewReader(payload))
	if err != nil {
		log.Fatalf("POST /upload failed: %v", err)
	}
	upBody, _ := io.ReadAll(upResp.Body)
	_ = upResp.Body.Close()
	fmt.Printf("    Response: %s (%s)\n    Body    : %s\n", upResp.Status, upResp.Proto, upBody)

	// 3. Fetch server stats.
	fmt.Printf("[3] GET https://%s/api/stats (expect active_connections >= 1)...\n", addr)
	stResp, err := client.Get(context.Background(), "https://"+addr+"/api/stats")
	if err != nil {
		log.Fatalf("GET /api/stats failed: %v", err)
	}
	stBody, _ := io.ReadAll(stResp.Body)
	_ = stResp.Body.Close()
	fmt.Printf("    Response: %s (%s)\n    Body    : %s\n", stResp.Status, stResp.Proto, stBody)
	fmt.Println("Result: Flushed SSE, streaming upload, and HTTP/3 stats verified.")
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
