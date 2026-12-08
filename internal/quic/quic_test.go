package quic

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"testing"
	"time"
)

func TestVarintRoundTripAndBoundaries(t *testing.T) {
	cases := []uint64{0, 1, 63, 64, 16383, 16384, 1<<30 - 1, 1 << 30, MaxVarint}
	for _, want := range cases {
		encoded, err := AppendVarint(nil, want)
		if err != nil {
			t.Fatalf("AppendVarint(%d) failed: %v", want, err)
		}
		got, rest, err := ReadVarint(encoded)
		if err != nil {
			t.Fatalf("ReadVarint(%d) failed: %v", want, err)
		}
		if got != want || len(rest) != 0 {
			t.Fatalf("round-trip mismatch: got=%d rest=%d want=%d", got, len(rest), want)
		}
	}
	if _, err := AppendVarint(nil, MaxVarint+1); err == nil {
		t.Fatal("expected error for varint > MaxVarint")
	}
	if _, _, err := ReadVarint([]byte{0x40}); err == nil {
		t.Fatal("expected error for truncated 2-byte varint")
	}
}

func TestCryptoKeyUpdateRetryTokenAndStatelessReset(t *testing.T) {
	cid := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	clientKey, serverKey, err := InitialKeys(Version1, cid)
	if err != nil {
		t.Fatalf("InitialKeys failed: %v", err)
	}
	nextServerKey, err := serverKey.NextKey()
	if err != nil {
		t.Fatalf("NextKey failed: %v", err)
	}
	if bytes.Equal(serverKey.secret, nextServerKey.secret) {
		t.Fatal("NextKey produced identical secret")
	}
	_ = clientKey

	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	token, err := StatelessResetToken(secret, cid)
	if err != nil {
		t.Fatalf("StatelessResetToken failed: %v", err)
	}
	pkt, err := AppendStatelessReset(nil, token, 42)
	if err != nil {
		t.Fatalf("AppendStatelessReset failed: %v", err)
	}
	if !IsStatelessReset(pkt, token) {
		t.Fatal("expected IsStatelessReset to return true")
	}
	pkt[len(pkt)-1] ^= 0xff
	if IsStatelessReset(pkt, token) {
		t.Fatal("expected tampered stateless reset to fail")
	}

	now := time.Now()
	ip := []byte{127, 0, 0, 1}
	origDCID := []byte{9, 8, 7, 6, 5, 4, 3, 2}
	retrySCID := []byte{1, 1, 2, 2, 3, 3, 4, 4}
	rtok, err := SealRetryToken(secret, ip, origDCID, retrySCID, now)
	if err != nil {
		t.Fatalf("SealRetryToken failed: %v", err)
	}
	gotOrig, err := OpenRetryToken(secret, rtok, ip, retrySCID, now.Add(time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("OpenRetryToken failed: %v", err)
	}
	if !bytes.Equal(gotOrig, origDCID) {
		t.Fatalf("origDCID mismatch: got %x want %x", gotOrig, origDCID)
	}
	if _, err := OpenRetryToken(secret, rtok, []byte{10, 0, 0, 1}, retrySCID, now, 30*time.Second); err == nil {
		t.Fatal("expected OpenRetryToken to reject mismatched IP")
	}
	if _, err := OpenRetryToken(secret, rtok, ip, retrySCID, now.Add(time.Minute), 30*time.Second); err == nil {
		t.Fatal("expected OpenRetryToken to reject expired token")
	}
}

func TestVersionNegotiationAndRetryPackets(t *testing.T) {
	vn, err := AppendVersionNegotiationPacket(nil, []byte{1, 2, 3, 4}, []byte{5, 6, 7, 8}, Version1, Version2)
	if err != nil {
		t.Fatalf("AppendVersionNegotiationPacket failed: %v", err)
	}
	hdr, err := ParsePacketHeader(vn)
	if err != nil {
		t.Fatalf("ParsePacketHeader(VN) failed: %v", err)
	}
	if hdr.Type != PacketVersionNegotiation || len(hdr.SupportedVersions) != 2 {
		t.Fatalf("unexpected VN header: %+v", hdr)
	}

	for _, ver := range []uint32{Version1, Version2} {
		retry, err := AppendRetryPacket(nil, ver, []byte{1, 2}, []byte{3, 4}, []byte{5, 6}, []byte("tok"))
		if err != nil {
			t.Fatalf("AppendRetryPacket(%#x) failed: %v", ver, err)
		}
		rh, err := ParsePacketHeader(retry)
		if err != nil {
			t.Fatalf("ParsePacketHeader(Retry %#x) failed: %v", ver, err)
		}
		if rh.Type != PacketRetry || len(rh.RetryIntegrityTag) != 16 {
			t.Fatalf("unexpected Retry header: %+v", rh)
		}
	}
}

func TestTransportParametersDefaultAndRoundTrip(t *testing.T) {
	p := DefaultServerTransportParameters()
	if !p.DisableActiveMigration {
		t.Fatal("expected DisableActiveMigration=true by default")
	}
	p.OriginalDestinationConnectionID = []byte{1, 2, 3, 4}
	p.InitialSourceConnectionID = []byte{5, 6, 7, 8}
	raw, err := AppendTransportParameters(p)
	if err != nil {
		t.Fatalf("AppendTransportParameters failed: %v", err)
	}
	parsed, err := ParseTransportParameters(raw)
	if err != nil {
		t.Fatalf("ParseTransportParameters failed: %v", err)
	}
	if !parsed.DisableActiveMigration || parsed.InitialMaxStreamsBidi != p.InitialMaxStreamsBidi {
		t.Fatalf("parsed transport parameters mismatch: %+v", parsed)
	}
}

func TestStreamManagerRetirementAndReplenishment(t *testing.T) {
	sm, err := NewStreamManager(StreamManagerConfig{
		IsClient:                       false,
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  64 << 10,
		InitialMaxStreamDataBidiRemote: 64 << 10,
		InitialMaxStreamDataUni:        64 << 10,
		InitialMaxStreamsBidi:          2,
		InitialMaxStreamsUni:           2,
		MaxTrackedStreams:              4,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Open and finish two client-initiated bidi streams (0 and 4).
	for _, sid := range []uint64{0, 4} {
		rs, err := sm.HandleStreamFrame(Frame{
			Type:     uint64(FrameStream) | 0x01, // FIN
			StreamID: sid,
			Data:     []byte("hi"),
			Fin:      true,
		})
		if err != nil {
			t.Fatalf("HandleStreamFrame(%d) failed: %v", sid, err)
		}
		buf := make([]byte, 8)
		n, rerr := rs.Read(buf)
		if n != 2 || (rerr != nil && rerr != io.EOF) {
			t.Fatalf("unexpected read(%d): n=%d err=%v", sid, n, rerr)
		}
		if !sm.RetireStream(sid) {
			t.Fatalf("RetireStream(%d) returned false", sid)
		}
	}
	// Late reordered frame for retired stream 0 must be ignored, not error or reopen.
	late, err := sm.HandleStreamFrame(Frame{
		Type:     uint64(FrameStream),
		StreamID: 0,
		Data:     []byte("hi"),
	})
	if err != nil || late != nil {
		t.Fatalf("expected late frame on retired stream to be ignored, got stream=%v err=%v", late, err)
	}
	updates := sm.DrainFlowControlUpdates()
	foundMaxStreams := false
	for _, u := range updates {
		if u.Type == uint64(FrameMaxStreamsBidi) && u.Maximum == 4 {
			foundMaxStreams = true
		}
	}
	if !foundMaxStreams {
		t.Fatalf("expected MAX_STREAMS_BIDI=4 replenishment, got %+v", updates)
	}
	// Stream 8 should now be admissible.
	if _, err := sm.HandleStreamFrame(Frame{Type: uint64(FrameStream), StreamID: 8, Data: []byte("ok")}); err != nil {
		t.Fatalf("expected stream 8 to be admissible after replenishment: %v", err)
	}
}

func TestRecoveryLossAndPTO(t *testing.T) {
	r := NewRecovery(DefaultMaxDatagramSize)
	t0 := time.Now()
	for pn := uint64(0); pn < 4; pn++ {
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0.Add(time.Duration(pn) * time.Millisecond),
			Bytes: 1200, AckEliciting: true, InFlight: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Acking packet 3 should declare packet 0 lost via PacketThreshold (3).
	ackFrame := Frame{
		Type:                uint64(FrameAck),
		LargestAcknowledged: 3,
		Ranges:              []AckRange{{Smallest: 3, Largest: 3}},
	}
	res, err := r.OnAck(ackFrame, t0.Add(20*time.Millisecond), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Acknowledged) != 1 || len(res.Lost) != 1 || res.Lost[0].Number != 0 {
		t.Fatalf("unexpected recovery result: acked=%d lost=%d", len(res.Acknowledged), len(res.Lost))
	}
	if delay := r.PacingDelay(1200, t0); delay != 0 {
		t.Fatalf("expected 0 initial pacing delay, got %v", delay)
	}
	r.OnPacedSend(1200, t0)
	if delay := r.PacingDelay(1200, t0); delay <= 0 {
		t.Fatalf("expected positive pacing delay after send, got %v", delay)
	}
}

func TestConnectionCoreCloseDrainAndPathChallenge(t *testing.T) {
	cert, err := testSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}
	tp := DefaultServerTransportParameters()
	tp.OriginalDestinationConnectionID = []byte{1, 2, 3, 4, 5, 6, 7, 8}
	tp.InitialSourceConnectionID = []byte{8, 7, 6, 5, 4, 3, 2, 1}
	tpBytes, err := AppendTransportParameters(tp)
	if err != nil {
		t.Fatal(err)
	}
	hs, err := NewServerTLSHandshake(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, Version1, tpBytes)
	if err != nil {
		t.Fatal(err)
	}
	sm, err := NewStreamManager(StreamManagerConfig{
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  64 << 10,
		InitialMaxStreamDataBidiRemote: 64 << 10,
		InitialMaxStreamDataUni:        64 << 10,
		InitialMaxStreamsBidi:          8,
		InitialMaxStreamsUni:           4,
	})
	if err != nil {
		t.Fatal(err)
	}
	core, err := NewConnectionCore(ConnectionCoreConfig{
		Version: Version1, DestinationCIDLength: 8, TLS: hs, ReceiveStreams: sm,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := core.InstallInitialKeys(tp.OriginalDestinationConnectionID); err != nil {
		t.Fatal(err)
	}
	if _, err := core.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	closeFrame, err := core.CloseWithError(true, 0x100, 0, "shutdown", now)
	if err != nil || len(closeFrame) == 0 {
		t.Fatalf("CloseWithError failed: frame=%d err=%v", len(closeFrame), err)
	}
	if core.State() != ConnectionStateClosing {
		t.Fatalf("expected ConnectionStateClosing, got %v", core.State())
	}
	if core.DrainExpired(now) {
		t.Fatal("expected drain not to be expired immediately")
	}
	if !core.DrainExpired(now.Add(10 * time.Second)) {
		t.Fatal("expected drain to expire after 3*PTO")
	}
	if core.State() != ConnectionStateClosed {
		t.Fatalf("expected ConnectionStateClosed, got %v", core.State())
	}
	_ = core.Close()
}

func FuzzParsePacketHeader(f *testing.F) {
	f.Add([]byte{0xc0, 0, 0, 0, 1, 4, 1, 2, 3, 4, 4, 5, 6, 7, 8, 0, 1, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ParsePacketHeader(data)
	})
}

func FuzzParseFrames(f *testing.F) {
	f.Add([]byte{0x01, 0x00, 0x06, 0x00, 0x02, 'h', 'i'})
	f.Fuzz(func(t *testing.T, data []byte) {
		_ = ParseFrames(data, func(Frame) error { return nil })
	})
}

func FuzzParseTransportParameters(f *testing.F) {
	raw, _ := AppendTransportParameters(DefaultServerTransportParameters())
	f.Add(raw)
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ParseTransportParameters(data)
	})
}

func BenchmarkVarintRoundTrip(b *testing.B) {
	buf := make([]byte, 0, 8)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf = buf[:0]
		buf, _ = AppendVarint(buf, 16384)
		_, _, _ = ReadVarint(buf)
	}
}

func BenchmarkPacketSealOpen(b *testing.B) {
	cid := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	clientKey, _, err := InitialKeys(Version1, cid)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("a"), 1024)
	spec := ProtectedPacketSpec{
		Type: PacketInitial, Version: Version1,
		DestinationConnectionID: cid, SourceConnectionID: cid,
		PacketNumber: 1, MaxPacketSize: 1500,
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		spec.PacketNumber = uint64(i)
		pkt, err := BuildProtectedPacket(clientKey, spec, payload)
		if err != nil {
			b.Fatal(err)
		}
		hdr, err := ParsePacketHeader(pkt)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := clientKey.OpenPacket(pkt, hdr, 0, false); err != nil {
			b.Fatal(err)
		}
	}
}

func testSelfSignedCert() (tls.Certificate, error) {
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
