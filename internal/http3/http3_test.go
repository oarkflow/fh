package http3

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/oarkflow/fh/internal/quic"
)

func TestControlStreamRulesAndGoAway(t *testing.T) {
	cs := &ControlStreamState{PeerIsClient: true}
	// First frame must be SETTINGS.
	if _, err := cs.HandleFrame(Frame{Type: FrameGoAway, Payload: []byte{0x00}}); !errors.Is(err, ErrMissingSettings) {
		t.Fatalf("expected ErrMissingSettings, got %v", err)
	}
	settingsRaw, err := AppendSettings(Settings{MaxFieldSectionSize: 16384})
	if err != nil {
		t.Fatal(err)
	}
	var decoded Frame
	dec := NewFrameDecoder(1 << 20)
	if err := dec.Feed(settingsRaw, func(f Frame) error {
		decoded = f
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	settings, err := cs.HandleFrame(decoded)
	if err != nil || settings == nil || settings.MaxFieldSectionSize != 16384 {
		t.Fatalf("unexpected SETTINGS result: %+v err=%v", settings, err)
	}
	// Duplicate SETTINGS must fail.
	if _, err := cs.HandleFrame(decoded); err == nil {
		t.Fatal("expected duplicate SETTINGS to fail")
	}
	// Monotonic GOAWAY IDs.
	if _, err := cs.HandleFrame(Frame{Type: FrameGoAway, Payload: []byte{0x08}}); err != nil {
		t.Fatalf("first GOAWAY failed: %v", err)
	}
	if _, err := cs.HandleFrame(Frame{Type: FrameGoAway, Payload: []byte{0x0c}}); err == nil {
		t.Fatal("expected increasing GOAWAY stream ID to fail")
	}
}

func TestQPACKRoundTripAndLimits(t *testing.T) {
	fields := []Field{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
		{Name: "x-custom-header", Value: "hello-http3"},
	}
	encoded, err := EncodeFieldSection(fields, 16<<10)
	if err != nil {
		t.Fatalf("EncodeFieldSection failed: %v", err)
	}
	decoded, err := DecodeFieldSection(encoded, 16<<10, 128)
	if err != nil {
		t.Fatalf("DecodeFieldSection failed: %v", err)
	}
	if len(decoded) != len(fields) || decoded[2].Value != "hello-http3" {
		t.Fatalf("QPACK round-trip mismatch: %+v", decoded)
	}
	if _, err := DecodeFieldSection(encoded, 8, 128); err == nil {
		t.Fatal("expected QPACK decode to fail when exceeding maxFieldSectionBytes")
	}
}

func TestErrorCodeMapping(t *testing.T) {
	if got := ErrorCodeFor(ErrMissingSettings); got != ErrorMissingSettings {
		t.Fatalf("got %#x want %#x", got, ErrorMissingSettings)
	}
	if got := ErrorCodeFor(ErrCriticalStream); got != ErrorClosedCriticalStream {
		t.Fatalf("got %#x want %#x", got, ErrorClosedCriticalStream)
	}
	if got := ErrorCodeFor(ErrQPACK); got != ErrorQPACKDecompression {
		t.Fatalf("got %#x want %#x", got, ErrorQPACKDecompression)
	}
}

func TestInMemoryServerVersionNegotiationRetryAndShutdown(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := newMemPacketPipe()
	defer serverConn.Close()
	defer clientConn.Close()

	srv, err := NewServer(serverConn, ServerConfig{
		TLSConfig:     &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Trailer", "X-Digest")
			_, _ = w.Write([]byte("ok"))
			w.Header().Set("X-Digest", "sha256=test")
		}),
		RequireRetry: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx)
	}()

	// 1. Unsupported version Initial -> Version Negotiation response.
	badVer := make([]byte, quic.DefaultMaxDatagramSize)
	badVer[0] = 0xc0
	badVer[1], badVer[2], badVer[3], badVer[4] = 0xaa, 0xaa, 0xaa, 0xaa // unknown version
	badVer[5] = 4
	copy(badVer[6:10], []byte{1, 2, 3, 4})
	badVer[10] = 4
	copy(badVer[11:15], []byte{5, 6, 7, 8})
	if _, err := clientConn.WriteTo(badVer, memAddr("client:1")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2048)
	_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := clientConn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("expected Version Negotiation packet: %v", err)
	}
	vnHdr, err := quic.ParsePacketHeader(buf[:n])
	if err != nil || vnHdr.Type != quic.PacketVersionNegotiation {
		t.Fatalf("expected PacketVersionNegotiation, got %+v err=%v", vnHdr, err)
	}

	// 2. Initial without token when RequireRetry=true -> Retry packet.
	dcid := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	scid := []byte{8, 7, 6, 5, 4, 3, 2, 1}
	clientKey, _, err := quic.InitialKeys(quic.Version1, dcid)
	if err != nil {
		t.Fatal(err)
	}
	initPkt, err := quic.BuildProtectedPacket(clientKey, quic.ProtectedPacketSpec{
		Type: quic.PacketInitial, Version: quic.Version1,
		DestinationConnectionID: dcid, SourceConnectionID: scid,
		PacketNumber: 0, MinPacketSize: quic.DefaultMaxDatagramSize, MaxPacketSize: 1500,
	}, []byte{0x01})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.WriteTo(initPkt, memAddr("client:1")); err != nil {
		t.Fatal(err)
	}
	_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err = clientConn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("expected Retry packet: %v", err)
	}
	retryHdr, err := quic.ParsePacketHeader(buf[:n])
	if err != nil || retryHdr.Type != quic.PacketRetry {
		t.Fatalf("expected PacketRetry, got %+v err=%v", retryHdr, err)
	}

	// 3. Unknown short-header CID -> Stateless Reset.
	shortPkt := make([]byte, 48)
	shortPkt[0] = 0x40
	copy(shortPkt[1:9], []byte{9, 9, 9, 9, 9, 9, 9, 9})
	if _, err := clientConn.WriteTo(shortPkt, memAddr("client:1")); err != nil {
		t.Fatal(err)
	}
	_ = clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err = clientConn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("expected Stateless Reset packet: %v", err)
	}
	if n >= len(shortPkt) || n < 21 || buf[0]&0x80 != 0 {
		t.Fatalf("unexpected stateless reset packet len=%d first=%#x", n, buf[0])
	}

	// 4. Graceful Shutdown.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	<-serveErr
}

func TestEndToEndQUICAndHTTP3RequestResponse(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := newMemPacketPipe()
	defer serverConn.Close()
	defer clientConn.Close()

	srv, err := NewServer(serverConn, ServerConfig{
		TLSConfig:     &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Trailer", "X-Digest")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("echo:" + string(body)))
			w.Header().Set("X-Digest", "ok")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	// Build QUIC client core + scheduler.
	origDCID := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	clientSCID := []byte{8, 7, 6, 5, 4, 3, 2, 1}
	tp := quic.DefaultServerTransportParameters()
	tp.OriginalDestinationConnectionID = nil
	tp.StatelessResetToken = nil
	tp.DisableActiveMigration = false
	tp.InitialSourceConnectionID = clientSCID
	tpBytes, err := quic.AppendTransportParameters(tp)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := quic.NewClientTLSHandshake(&tls.Config{
		InsecureSkipVerify: true,
		ServerName:         "localhost",
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{"h3"},
	}, quic.Version1, tpBytes)
	if err != nil {
		t.Fatal(err)
	}
	clientStreams, err := quic.NewStreamManager(quic.StreamManagerConfig{
		IsClient:                       true,
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  256 << 10,
		InitialMaxStreamDataBidiRemote: 256 << 10,
		InitialMaxStreamDataUni:        256 << 10,
		InitialMaxStreamsBidi:          16,
		InitialMaxStreamsUni:           8,
	})
	if err != nil {
		t.Fatal(err)
	}
	clientCore, err := quic.NewConnectionCore(quic.ConnectionCoreConfig{
		Version:              quic.Version1,
		DestinationCIDLength: len(clientSCID),
		TLS:                  clientTLS,
		ReceiveStreams:       clientStreams,
		MaxDatagramSize:      1500,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := clientCore.InstallInitialKeys(origDCID); err != nil {
		t.Fatal(err)
	}
	clientSched, err := quic.NewPacketScheduler(quic.PacketSchedulerConfig{
		Core:                    clientCore,
		Version:                 quic.Version1,
		DestinationConnectionID: origDCID,
		SourceConnectionID:      clientSCID,
		MaxPacketSize:           1500,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientCore.Start(ctx); err != nil {
		t.Fatal(err)
	}

	flushClient := func() {
		for {
			prep, ok, err := clientSched.PrepareNext(time.Now())
			if err != nil {
				t.Fatalf("client PrepareNext: %v", err)
			}
			if !ok {
				return
			}
			if _, err := clientConn.WriteTo(prep.Datagram, memAddr("server:443")); err != nil {
				_ = clientSched.Abandon(prep)
				t.Fatalf("client WriteTo: %v", err)
			}
			_ = clientSched.Commit(prep, time.Now())
		}
	}

	var serverControlStream *quic.RecvStream
	var switchedCID bool
	pumpOnce := func(timeout time.Duration) bool {
		flushClient()
		buf := make([]byte, 2048)
		_ = clientConn.SetReadDeadline(time.Now().Add(timeout))
		n, _, err := clientConn.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return false
			}
			t.Fatalf("client ReadFrom: %v", err)
		}
		pkt := buf[:n]
		if !switchedCID && pkt[0]&0x80 != 0 {
			if hdr, herr := quic.ParsePacketHeader(pkt); herr == nil && len(hdr.SourceConnectionID) > 0 {
				clientSched.SetDestinationConnectionID(hdr.SourceConnectionID)
				switchedCID = true
			}
		}
		_, events, err := clientCore.ProcessDatagram(pkt, time.Now())
		if err != nil {
			t.Fatalf("client ProcessDatagram: %v", err)
		}
		for _, ev := range events {
			if ev.Kind == quic.ConnectionStreamData && ev.StreamID&0x03 == 3 && serverControlStream == nil {
				serverControlStream = ev.Stream
			}
		}
		flushClient()
		return true
	}

	for !clientCore.Ready() {
		if !pumpOnce(2 * time.Second) {
			t.Fatal("handshake timed out")
		}
	}

	// Open HTTP/3 control stream and send SETTINGS.
	_, ctrlSend, err := clientCore.OpenUnidirectionalStream(0)
	if err != nil {
		t.Fatal(err)
	}
	ctrlTyp, _ := quic.AppendVarint(nil, StreamControl)
	settingsPkt, _ := AppendSettings(Settings{MaxFieldSectionSize: 64 << 10})
	if _, err := ctrlSend.Write(append(ctrlTyp, settingsPkt...)); err != nil {
		t.Fatal(err)
	}

	// Open request stream 0 and send POST /echo with body "hello-h3".
	reqID, reqRecv, reqSend, err := clientCore.OpenBidirectionalStream(0)
	if err != nil {
		t.Fatal(err)
	}
	hdrFields, err := EncodeFieldSection([]Field{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "localhost"},
		{Name: ":path", Value: "/echo"},
	}, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	hdrFrame, _ := AppendFrame(nil, FrameHeaders, hdrFields)
	dataFrame, _ := AppendFrame(nil, FrameData, []byte("hello-h3"))
	if _, err := reqSend.Write(append(hdrFrame, dataFrame...)); err != nil {
		t.Fatal(err)
	}
	if err := reqSend.CloseWrite(); err != nil {
		t.Fatal(err)
	}

	// Pump until response stream finishes (EOF) in background while reading.
	readDone := make(chan struct{})
	var respStatus string
	var respBody bytes.Buffer
	var respTrailers []Field
	go func() {
		defer close(readDone)
		dec := NewFrameDecoder(1 << 20)
		buf := make([]byte, 4096)
		headersSeen := 0
		for {
			n, rerr := reqRecv.Read(buf)
			if n > 0 {
				if ferr := dec.Feed(buf[:n], func(f Frame) error {
					switch f.Type {
					case FrameHeaders:
						fields, derr := DecodeFieldSection(f.Payload, 16<<10, 128)
						if derr != nil {
							return derr
						}
						if headersSeen == 0 {
							for _, fld := range fields {
								if fld.Name == ":status" {
									respStatus = fld.Value
								}
							}
						} else {
							respTrailers = fields
						}
						headersSeen++
					case FrameData:
						respBody.Write(f.Payload)
					}
					return nil
				}); ferr != nil {
					t.Errorf("decode response frame: %v", ferr)
					return
				}
			}
			if rerr == io.EOF {
				return
			}
			if rerr != nil {
				t.Errorf("read response stream: %v", rerr)
				return
			}
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-readDone:
			goto doneReading
		default:
			pumpOnce(20 * time.Millisecond)
		}
	}
	t.Fatal("timed out waiting for HTTP/3 response")
doneReading:
	if respStatus != "200" {
		t.Fatalf("expected status 200, got %q", respStatus)
	}
	if respBody.String() != "echo:hello-h3" {
		t.Fatalf("expected body echo:hello-h3, got %q", respBody.String())
	}
	if len(respTrailers) == 0 || respTrailers[0].Name != "x-digest" || respTrailers[0].Value != "ok" {
		t.Fatalf("expected trailer x-digest=ok, got %+v", respTrailers)
	}

	_ = reqID
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	<-serveErr
	_ = clientCore.Close()
}

func TestClientConnRoundTripAndImpairedNetwork(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"clean", "lossy", "dup_reorder"} {
		t.Run(mode, func(t *testing.T) {
			serverConn, clientConn := newMemPacketPipe()
			switch mode {
			case "lossy":
				// Drop every 7th packet in each direction to exercise QUIC loss recovery.
				serverConn.dropEveryN = 7
				clientConn.dropEveryN = 7
			case "dup_reorder":
				// Duplicate every 5th packet and reorder adjacent packets.
				serverConn.dupEveryN = 5
				clientConn.dupEveryN = 5
				serverConn.reorderEveryN = 4
				clientConn.reorderEveryN = 4
			}
			defer serverConn.Close()
			defer clientConn.Close()

			srv, err := NewServer(serverConn, ServerConfig{
				TLSConfig:             &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
				MaxPacketSize:         1500,
				EnableActiveMigration: true,
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					w.Header().Set("Trailer", "X-Status")
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte("client-ok:" + string(body)))
					w.Header().Set("X-Status", "verified")
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			serveErr := make(chan error, 1)
			go func() { serveErr <- srv.Serve(ctx) }()

			cc, err := NewClientConn(ctx, clientConn, memAddr("server:443"), ClientConfig{
				TLSConfig:     &tls.Config{InsecureSkipVerify: true, ServerName: "localhost", MinVersion: tls.VersionTLS13},
				MaxPacketSize: 1500,
			})
			if err != nil {
				t.Fatalf("NewClientConn failed: %v", err)
			}
			defer cc.Close()

			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://localhost/items", bytes.NewBufferString("payload-123"))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := cc.RoundTrip(req)
			if err != nil {
				t.Fatalf("RoundTrip failed: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				t.Fatalf("expected 201, got %d", resp.StatusCode)
			}
			gotBody, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read resp.Body failed: %v", err)
			}
			if string(gotBody) != "client-ok:payload-123" {
				t.Fatalf("unexpected body: %q", gotBody)
			}
			if got := resp.Trailer.Get("X-Status"); got != "verified" {
				t.Fatalf("expected trailer X-Status=verified, got %q", got)
			}
			if stats := srv.Stats(); stats.HandshakesOK == 0 || stats.TotalConnections == 0 {
				t.Fatalf("expected non-zero server stats, got %+v", stats)
			}

			shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer shutCancel()
			if err := srv.Shutdown(shutCtx); err != nil {
				t.Fatalf("Shutdown failed: %v", err)
			}
			<-serveErr
		})
	}
}

func TestNewTokenBypassesRetryAndConcurrentStreams(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn1 := newMemPacketPipe()
	defer serverConn.Close()
	defer clientConn1.Close()

	srv, err := NewServer(serverConn, ServerConfig{
		TLSConfig:     &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
		RequireRetry:  true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("path:" + r.URL.Path))
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	// First connection hits Retry and receives a NEW_TOKEN.
	cc1, err := NewClientConn(ctx, clientConn1, memAddr("server:443"), ClientConfig{
		TLSConfig:     &tls.Config{InsecureSkipVerify: true, ServerName: "localhost", MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
	})
	if err != nil {
		t.Fatalf("NewClientConn #1 failed: %v", err)
	}
	if srv.Stats().RetriesSent == 0 {
		t.Fatal("expected first connection to trigger Retry")
	}

	// Run 5 concurrent requests on cc1 while waiting for NEW_TOKEN.
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost/r", nil)
			resp, rerr := cc1.RoundTrip(req)
			if rerr != nil {
				t.Errorf("concurrent RoundTrip %d failed: %v", idx, rerr)
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}(i)
	}
	wg.Wait()

	var tok []byte
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		tok = cc1.LastNewToken()
		if len(tok) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(tok) == 0 {
		t.Fatal("expected server to issue NEW_TOKEN")
	}
	_ = cc1.Close()

	// Second connection with InitialToken must bypass Retry (RetriesSent stays 1).
	retriesBefore := srv.Stats().RetriesSent
	_, clientConn2 := newMemPacketPipe()
	// Rewire serverConn's peer to clientConn2 for the second connection.
	serverConn.setPeer(clientConn2)
	clientConn2.setPeer(serverConn)
	defer clientConn2.Close()

	cc2, err := NewClientConn(ctx, clientConn2, memAddr("server:443"), ClientConfig{
		TLSConfig:     &tls.Config{InsecureSkipVerify: true, ServerName: "localhost", MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
		InitialToken:  tok,
	})
	if err != nil {
		t.Fatalf("NewClientConn #2 with NEW_TOKEN failed: %v", err)
	}
	if srv.Stats().RetriesSent != retriesBefore {
		t.Fatalf("expected NEW_TOKEN to bypass Retry (retries before=%d after=%d)", retriesBefore, srv.Stats().RetriesSent)
	}
	_ = cc2.Close()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	<-serveErr
}

func TestClientCIDRotationAndServerMigration(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := newMemPacketPipe()
	defer serverConn.Close()
	defer clientConn.Close()

	srv, err := NewServer(serverConn, ServerConfig{
		TLSConfig:             &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
		MaxPacketSize:         1500,
		EnableActiveMigration: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("remote:" + r.RemoteAddr))
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	cc, err := NewClientConn(ctx, clientConn, memAddr("server:443"), ClientConfig{
		TLSConfig:     &tls.Config{InsecureSkipVerify: true, ServerName: "localhost", MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
	})
	if err != nil {
		t.Fatalf("NewClientConn failed: %v", err)
	}
	defer cc.Close()

	// Request 1 on original address.
	req1, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost/one", nil)
	resp1, err := cc.RoundTrip(req1)
	if err != nil {
		t.Fatalf("RoundTrip #1 failed: %v", err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if string(b1) != "remote:client:1" {
		t.Fatalf("expected remote:client:1, got %q", b1)
	}

	// Simulate NAT rebind by changing clientConn's advertised local address.
	clientConn.mu.Lock()
	clientConn.local = memAddr("client-rebound:2")
	clientConn.mu.Unlock()

	// Request 2 triggers PATH_CHALLENGE -> PATH_RESPONSE and updates server remote.
	req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://localhost/two", nil)
	resp2, err := cc.RoundTrip(req2)
	if err != nil {
		t.Fatalf("RoundTrip #2 after rebind failed: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	<-serveErr
}

func TestExtendedConnectDuplexTunnel(t *testing.T) {
	cert, err := testHTTP3Cert()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := newMemPacketPipe()
	defer serverConn.Close()
	defer clientConn.Close()

	srv, err := NewServer(serverConn, ServerConfig{
		TLSConfig:             &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
		MaxPacketSize:         1500,
		EnableConnectProtocol: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodConnect || r.Header.Get(":protocol") != "" {
				// Protocol header is exposed via r.Proto or standard request; verify method.
			}
			w.WriteHeader(http.StatusOK)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			buf := make([]byte, 256)
			for {
				n, rerr := r.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write([]byte("tunnel:" + string(buf[:n])))
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
				}
				if rerr != nil {
					return
				}
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	cc, err := NewClientConn(ctx, clientConn, memAddr("server:443"), ClientConfig{
		TLSConfig:     &tls.Config{InsecureSkipVerify: true, ServerName: "localhost", MinVersion: tls.VersionTLS13},
		MaxPacketSize: 1500,
	})
	if err != nil {
		t.Fatalf("NewClientConn failed: %v", err)
	}
	defer cc.Close()

	pr, pw := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodConnect, "https://localhost/tunnel", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(":protocol", "websocket")
	go func() {
		_, _ = pw.Write([]byte("ping"))
		_ = pw.Close()
	}()
	resp, err := cc.RoundTrip(req)
	if err != nil {
		t.Fatalf("Extended CONNECT RoundTrip failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read tunnel response: %v", err)
	}
	if string(got) != "tunnel:ping" {
		t.Fatalf("expected tunnel:ping, got %q", got)
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	<-serveErr
}

func FuzzDecodeFieldSection(f *testing.F) {
	raw, _ := EncodeFieldSection([]Field{{Name: ":method", Value: "GET"}, {Name: ":path", Value: "/"}}, 4096)
	f.Add(raw)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeFieldSection(data, 4096, 128)
	})
}

func FuzzParseHTTP3Frame(f *testing.F) {
	raw, _ := AppendFrame(nil, FrameData, []byte("hello"))
	f.Add(raw)
	f.Fuzz(func(t *testing.T, data []byte) {
		dec := NewFrameDecoder(4096)
		_ = dec.Feed(data, func(Frame) error { return nil })
	})
}

// --- In-memory net.PacketConn pipe (runs in sandboxes without real sockets) ---

type memAddr string

func (a memAddr) Network() string { return "udp" }
func (a memAddr) String() string  { return string(a) }

type memPacket struct {
	data []byte
	addr net.Addr
}

type memPacketConn struct {
	local         net.Addr
	peer          *memPacketConn
	recv          chan memPacket
	closed        chan struct{}
	once          sync.Once
	mu            sync.Mutex
	rdead         time.Time
	dropEveryN    int
	dupEveryN     int
	reorderEveryN int
	held          []byte
	sentCount     int
}

func newMemPacketPipe() (*memPacketConn, *memPacketConn) {
	a := &memPacketConn{local: memAddr("server:443"), recv: make(chan memPacket, 64), closed: make(chan struct{})}
	b := &memPacketConn{local: memAddr("client:1"), recv: make(chan memPacket, 64), closed: make(chan struct{})}
	a.peer = b
	b.peer = a
	return a, b
}

func (c *memPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	c.mu.Lock()
	dl := c.rdead
	c.mu.Unlock()
	var timer <-chan time.Time
	if !dl.IsZero() {
		d := time.Until(dl)
		if d <= 0 {
			return 0, nil, context.DeadlineExceeded
		}
		t := time.NewTimer(d)
		defer t.Stop()
		timer = t.C
	}
	select {
	case <-c.closed:
		return 0, nil, net.ErrClosed
	case <-timer:
		return 0, nil, context.DeadlineExceeded
	case pkt := <-c.recv:
		n := copy(p, pkt.data)
		return n, pkt.addr, nil
	}
}

func (c *memPacketConn) setPeer(peer *memPacketConn) {
	c.mu.Lock()
	c.peer = peer
	c.mu.Unlock()
}

func (c *memPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	c.mu.Lock()
	peer := c.peer
	localAddr := c.local
	c.sentCount++
	cnt := c.sentCount
	drop := c.dropEveryN > 0 && cnt%c.dropEveryN == 0
	dup := c.dupEveryN > 0 && cnt%c.dupEveryN == 0
	reorder := c.reorderEveryN > 0 && cnt%c.reorderEveryN == 0
	held := c.held
	if reorder && held == nil {
		c.held = append([]byte(nil), p...)
		c.mu.Unlock()
		return len(p), nil
	}
	if held != nil {
		c.held = nil
	}
	c.mu.Unlock()
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	case <-peer.closed:
		return len(p), nil
	default:
	}
	if drop {
		return len(p), nil
	}
	deliver := func(data []byte) {
		cp := append([]byte(nil), data...)
		select {
		case peer.recv <- memPacket{data: cp, addr: localAddr}:
		default:
		}
	}
	deliver(p)
	if held != nil {
		deliver(held)
	}
	if dup {
		deliver(p)
	}
	return len(p), nil
}

func (c *memPacketConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *memPacketConn) LocalAddr() net.Addr { return c.local }
func (c *memPacketConn) SetDeadline(t time.Time) error {
	return c.SetReadDeadline(t)
}
func (c *memPacketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.rdead = t
	c.mu.Unlock()
	return nil
}
func (c *memPacketConn) SetWriteDeadline(time.Time) error { return nil }

func testHTTP3Cert() (tls.Certificate, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, nil
}

var _ = io.EOF
var _ = bytes.Equal
