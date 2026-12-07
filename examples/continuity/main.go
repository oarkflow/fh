// Command continuity demonstrates shared, replayable sessions over FHX/HTTP,
// SSE, WebSocket, and MIRA. Its standalone module links pgx; fh itself remains
// independent of any database/sql driver.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"embed"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/mira/devpki"
	"github.com/oarkflow/fh/pkg/continuity"
	"github.com/oarkflow/fh/protocol"
)

//go:embed web/*
var browserAssets embed.FS

func main() {
	driver := os.Getenv("FH_CONTINUITY_SQL_DRIVER")
	if driver == "" {
		driver = "pgx"
	}
	dsn := os.Getenv("FH_CONTINUITY_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err = db.Ping(); err != nil {
		log.Fatal(err)
	}
	store, err := continuity.NewPostgresStore(db, "fh_continuity_")
	if err != nil {
		log.Fatal(err)
	}
	if err = store.Migrate(context.Background()); err != nil {
		log.Fatal(err)
	}

	app := fh.New(
		fh.WithSecureByDefault(true),
		fh.WithShutdownTimeout(5*time.Second),
	)
	adapter := &continuity.Adapter{Store: store, Owner: func(fh.Ctx) string { return "local-demo-user" }}
	if err = adapter.RegisterHTTP(app, "/continuity"); err != nil {
		log.Fatal(err)
	}
	if err = adapter.RegisterFHX(app, "/continuity"); err != nil {
		log.Fatal(err)
	}
	webFS, err := fs.Sub(browserAssets, "web")
	if err != nil {
		log.Fatal(err)
	}
	app.StaticFS("/continuity-ui", webFS)
	app.Get("/", func(c fh.Ctx) error { return c.Redirect("/continuity-ui/", fh.StatusFound) })

	// Local demo identity only. Replace with authenticated principal extraction
	// in any deployed application; never accept the owner from request payloads.
	serverTLS, err := miraServerTLS(os.Getenv("MIRA_CERT_DIR"))
	if err != nil {
		log.Fatal(err)
	}
	miraServer, err := app.ListenMIRATLS("127.0.0.1:7447", "127.0.0.1:7448", serverTLS, fh.MIRAOptions{MaxChannels: 64})
	if err != nil {
		log.Fatal(err)
	}
	miraServer.SetChannelAuthorizer(func(identity string, _ protocol.ChannelConfig) bool { return identity == "local-demo-user" })
	go func() {
		if err := app.ServeMIRA(context.Background(), miraServer, adapter.HandleMIRA); err != nil {
			log.Printf("MIRA stopped: %v", err)
		}
	}()

	log.Printf("continuity HTTP/SSE/WebSocket listening on :8080; MIRA TLS=%s UDP=%s (press Ctrl+C to stop; Ctrl+Z suspends and keeps ports open)", miraServer.TLSAddr(), miraServer.Addr())
	if err := app.ListenWithGracefulShutdown(":8080"); err != nil {
		log.Fatal(err)
	}
}

func miraServerTLS(certDir string) (*tls.Config, error) {
	if certDir == "" {
		pki, err := devpki.New()
		if err != nil {
			return nil, err
		}
		return pki.ServerTLS()
	}
	serverCert, err := tls.LoadX509KeyPair(filepath.Join(certDir, "server.pem"), filepath.Join(certDir, "server.key"))
	if err != nil {
		return nil, err
	}
	rootPEM, err := os.ReadFile(filepath.Join(certDir, "root.pem"))
	if err != nil {
		return nil, err
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(rootPEM) {
		return nil, errors.New("continuity: MIRA CA file contains no certificates")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
	}, nil
}
