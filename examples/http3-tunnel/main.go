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

// RFC 9220 Extended CONNECT duplex tunnel over HTTP/3 (e.g. websocket or
// connect-tcp multiplexed over a single QUIC connection).
func main() {
	addr := flag.String("addr", "127.0.0.1:8445", "TLS/HTTP3 listen address")
	clientMode := flag.Bool("client", false, "run built-in HTTP/3 Extended CONNECT client against -addr instead of starting the server")
	flag.Parse()

	if *clientMode {
		runClient(*addr)
		return
	}

	dir, err := os.MkdirTemp("", "fh-http3-tunnel-*")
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
		fh.WithHTTP3Options(fh.HTTP3Options{
			EnableConnectProtocol: true,
			MaxConnections:        1024,
			MaxConcurrentRequests: 256,
		}),
	)

	app.Connect("/tunnel", func(c fh.Ctx) error {
		return fh.HTTP3Tunnel(c, func(protocol string, body io.Reader, w io.Writer, flush func()) error {
			log.Printf("[server] tunnel opened: path=%s protocol=%s remote=%s", c.Path(), protocol, c.IP())
			buf := make([]byte, 4096)
			for {
				n, rerr := body.Read(buf)
				if n > 0 {
					log.Printf("[server] tunnel recv %d bytes -> echoing with [%s] prefix", n, protocol)
					if _, werr := w.Write([]byte("[" + protocol + "] ")); werr != nil {
						return werr
					}
					if _, werr := w.Write(buf[:n]); werr != nil {
						return werr
					}
					flush()
				}
				if rerr != nil {
					if rerr == io.EOF {
						log.Printf("[server] tunnel closed cleanly (EOF)")
						return nil
					}
					return rerr
				}
			}
		})
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("HTTP/3 Extended CONNECT tunnel listening on %s (CONNECT /tunnel)", *addr)
	if err := app.ListenTLSContext(ctx, *addr, certFile, keyFile); err != nil && ctx.Err() == nil {
		log.Fatalf("server error: %v", err)
	}
}

func runClient(addr string) {
	fmt.Println("=== HTTP/3 Extended CONNECT Tunnel Demo (RFC 9220) ===")
	fmt.Println("What this does : Negotiates SETTINGS_ENABLE_CONNECT_PROTOCOL=1 and opens a duplex tunnel")
	fmt.Println("                 over a single HTTP/3 stream using :method=CONNECT and :protocol=websocket.")
	fmt.Println("What to expect : 200 OK (HTTP/3.0), followed by echoed '[websocket] ...' frames.")
	fmt.Println()

	client := fh.NewHTTP3Client(fh.HTTP3ClientConfig{
		TLSConfig: &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13},
		Timeout:   5 * time.Second,
	})
	defer client.Close()

	pr, pw := io.Pipe()
	go func() {
		_, _ = io.WriteString(pw, "hello over extended CONNECT\n")
		_, _ = io.WriteString(pw, "second frame on the same duplex stream\n")
		_ = pw.Close()
	}()

	fmt.Printf("[1] Sending CONNECT https://%s/tunnel (:protocol=websocket)...\n", addr)
	resp, err := client.ConnectTunnel(context.Background(), "https://"+addr+"/tunnel", "websocket", pr)
	if err != nil {
		log.Fatalf("CONNECT /tunnel failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Printf("[2] Response : %s (%s)\n", resp.Status, resp.Proto)
	fmt.Printf("[3] Echoed   :\n%s", body)
	fmt.Println("Result       : Duplex HTTP/3 tunnel succeeded without HTTP/1.1 Upgrade.")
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
