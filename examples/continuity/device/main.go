// Command device publishes one idempotent telemetry reading through MIRA.
// Generate matching test credentials with the continuity README instructions.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/pkg/continuity"
	"github.com/oarkflow/fh/protocol"
)

func main() {
	tcp := flag.String("tcp", "127.0.0.1:7448", "MIRA TLS bootstrap address")
	udp := flag.String("udp", "127.0.0.1:7447", "MIRA encrypted UDP address")
	name := flag.String("name", "localhost", "MIRA server certificate DNS name")
	certPath := flag.String("cert", "dev-certs/client.pem", "device mTLS certificate")
	keyPath := flag.String("key", "dev-certs/client.key", "device mTLS private key")
	caPath := flag.String("ca", "dev-certs/root.pem", "development CA certificate")
	sessionID := flag.String("session", "", "provisioned continuity session ID")
	eventID := flag.String("event-id", "", "durable idempotency key for this reading")
	temperature := flag.Float64("temperature", 3.8, "temperature in Celsius")
	battery := flag.Int("battery", 74, "battery percent")
	flag.Parse()
	if *sessionID == "" || *eventID == "" {
		log.Fatal("-session and -event-id are required; reuse the same -event-id when retrying this reading")
	}

	clientCert, err := tls.LoadX509KeyPair(*certPath, *keyPath)
	if err != nil {
		log.Fatal(err)
	}
	caPEM, err := os.ReadFile(*caPath)
	if err != nil {
		log.Fatal(err)
	}
	serverRoots := x509.NewCertPool()
	if !serverRoots.AppendCertsFromPEM(caPEM) {
		log.Fatal("CA file contains no certificates")
	}
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      serverRoots,
		ServerName:   *name,
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := fh.NewMIRAClient(tlsConfig, fh.MIRAOptions{})
	if err != nil {
		log.Fatal(err)
	}
	session, err := client.Connect(ctx, *tcp, *udp)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close(context.Background())
	channel, err := session.OpenChannel(ctx, protocol.ChannelConfig{Delivery: protocol.ReliableOrdered})
	if err != nil {
		log.Fatal(err)
	}

	payload, err := json.Marshal(map[string]any{"temperature_c": *temperature, "battery_pct": *battery})
	if err != nil {
		log.Fatal(err)
	}
	envelope, err := continuity.Encode(continuity.Envelope{
		Version: continuity.Version, Type: "publish", EventType: "sensor.reading",
		SessionID: *sessionID, EventID: *eventID, Payload: payload,
	})
	if err != nil {
		log.Fatal(err)
	}
	messageID, err := channel.Send(ctx, envelope)
	if err != nil {
		log.Fatal(err)
	}
	if _, err = channel.AwaitReceipt(ctx, messageID, protocol.AckStored); err != nil {
		log.Fatal(err)
	}
	reply, err := channel.Receive(ctx)
	if err != nil {
		log.Fatal(err)
	}
	stored, err := continuity.Decode(reply.Payload)
	if err != nil {
		log.Fatal(err)
	}
	if stored.Type != "stored" || stored.EventID != *eventID {
		log.Fatalf("unexpected MIRA response: type=%q event_id=%q", stored.Type, stored.EventID)
	}
	fmt.Printf("reading stored in session %s at cursor %d (event %s)\n", stored.SessionID, stored.Cursor, stored.EventID)
}
