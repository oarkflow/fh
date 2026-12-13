package quic

import (
	"crypto/tls"
	"testing"
	"time"
)

func TestFrameLegalityByEncryptionLevel(t *testing.T) {
	// Initial & Handshake only allow PADDING, PING, ACK, ACK_ECN, CRYPTO, CONNECTION_CLOSE.
	for _, lvl := range []tls.QUICEncryptionLevel{tls.QUICEncryptionLevelInitial, tls.QUICEncryptionLevelHandshake} {
		for _, allowed := range []uint64{uint64(FramePadding), uint64(FramePing), uint64(FrameAck), uint64(FrameAckECN), uint64(FrameCrypto), uint64(FrameConnectionClose)} {
			if !frameAllowedAtLevel(allowed, lvl) {
				t.Fatalf("expected frame %#x to be allowed at level %v", allowed, lvl)
			}
		}
		for _, forbidden := range []uint64{uint64(FrameStream), uint64(FrameMaxData), uint64(FrameHandshakeDone), uint64(FrameNewConnectionID), uint64(FramePathChallenge)} {
			if frameAllowedAtLevel(forbidden, lvl) {
				t.Fatalf("expected frame %#x to be forbidden at level %v", forbidden, lvl)
			}
		}
	}
	// 0-RTT is disabled.
	if frameAllowedAtLevel(uint64(FrameStream), tls.QUICEncryptionLevelEarly) {
		t.Fatal("expected 0-RTT frames to be forbidden")
	}
	// Application forbids CRYPTO, allows HANDSHAKE_DONE and STREAM.
	if frameAllowedAtLevel(uint64(FrameCrypto), tls.QUICEncryptionLevelApplication) {
		t.Fatal("expected CRYPTO to be forbidden at Application level")
	}
	if !frameAllowedAtLevel(uint64(FrameHandshakeDone), tls.QUICEncryptionLevelApplication) {
		t.Fatal("expected HANDSHAKE_DONE to be allowed at Application level")
	}
}

func TestTransportParametersValidationEdgeCases(t *testing.T) {
	// Out-of-range MaxUDPPayloadSize.
	bad := DefaultServerTransportParameters()
	bad.MaxUDPPayloadSize = 1199
	if _, err := AppendTransportParameters(bad); err == nil {
		t.Fatal("expected error for MaxUDPPayloadSize < 1200")
	}
	bad.MaxUDPPayloadSize = 65528
	if _, err := AppendTransportParameters(bad); err == nil {
		t.Fatal("expected error for MaxUDPPayloadSize > 65527")
	}

	// Invalid AckDelayExponent (> 20) and ActiveConnectionIDLimit (< 2).
	bad = DefaultServerTransportParameters()
	bad.AckDelayExponent = 21
	if _, err := AppendTransportParameters(bad); err == nil {
		t.Fatal("expected error for AckDelayExponent > 20")
	}
	bad = DefaultServerTransportParameters()
	bad.ActiveConnectionIDLimit = 1
	if _, err := AppendTransportParameters(bad); err == nil {
		t.Fatal("expected error for ActiveConnectionIDLimit < 2")
	}

	// Client must not send server-only parameters.
	clientTP := TransportParameters{
		InitialSourceConnectionID:       []byte{1, 2, 3, 4},
		OriginalDestinationConnectionID: []byte{5, 6, 7, 8},
	}
	if err := clientTP.ValidateClient([]byte{1, 2, 3, 4}); err == nil {
		t.Fatal("expected ValidateClient to reject OriginalDestinationConnectionID")
	}

	// Server must match OriginalDestinationConnectionID and RetrySourceConnectionID.
	serverTP := TransportParameters{
		OriginalDestinationConnectionID: []byte{1, 2, 3, 4},
		InitialSourceConnectionID:       []byte{5, 6, 7, 8},
		RetrySourceConnectionID:         []byte{9, 9, 9, 9},
	}
	if err := serverTP.ValidateServer([]byte{1, 2, 3, 4}, []byte{0, 0, 0, 0}, []byte{5, 6, 7, 8}); err == nil {
		t.Fatal("expected ValidateServer to reject mismatched RetrySourceConnectionID")
	}
	if err := serverTP.ValidateServer([]byte{1, 2, 3, 4}, []byte{9, 9, 9, 9}, []byte{5, 6, 7, 8}); err != nil {
		t.Fatalf("expected ValidateServer to succeed: %v", err)
	}
}

func TestStreamResetFinalSizeAndFlowControlBounds(t *testing.T) {
	sm, err := NewStreamManager(StreamManagerConfig{
		IsClient:                       false,
		InitialMaxData:                 10,
		InitialMaxStreamDataBidiLocal:  10,
		InitialMaxStreamDataBidiRemote: 10,
		InitialMaxStreamDataUni:        10,
		InitialMaxStreamsBidi:          1,
		InitialMaxStreamsUni:           1,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Exceeding stream limit (stream 4 is 2nd client bidi stream when maxStreamsBidi=1).
	if _, err := sm.HandleStreamFrame(Frame{Type: uint64(FrameStream), StreamID: 4, Data: []byte("x")}); err == nil {
		t.Fatal("expected stream limit error for stream 4")
	}
	// Exceeding connection/stream flow control.
	if _, err := sm.HandleStreamFrame(Frame{Type: uint64(FrameStream), StreamID: 0, Data: make([]byte, 11)}); err == nil {
		t.Fatal("expected flow control error for > 10 bytes")
	}
	// Valid stream frame with FIN at size 5, then conflicting RESET_STREAM with FinalSize 6.
	if _, err := sm.HandleStreamFrame(Frame{Type: uint64(FrameStream) | 0x01, StreamID: 0, Data: []byte("hello"), Fin: true}); err != nil {
		t.Fatalf("valid frame failed: %v", err)
	}
	if _, err := sm.HandleResetStream(0, 6, 0x1); err == nil {
		t.Fatal("expected final size mismatch error on RESET_STREAM")
	}
}

func TestAckECNAndGapRanges(t *testing.T) {
	r := NewRecovery(DefaultMaxDatagramSize)
	t0 := time.Now()
	for pn := uint64(0); pn < 6; pn++ {
		codepoint := uint8(0)
		switch pn {
		case 0:
			codepoint = 0x02 // ECT(0)
		case 1, 4:
			codepoint = 0x01 // ECT(1)
		}
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0.Add(time.Duration(pn) * time.Millisecond),
			Bytes: 1200, ECNCodepoint: codepoint, AckEliciting: true, InFlight: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// ACK-ECN frame acknowledging [4..5] and [0..1], leaving gap at 2..3.
	frameBytes, err := AppendAckFrame(nil, []AckRange{
		{Smallest: 4, Largest: 5},
		{Smallest: 0, Largest: 1},
	}, 0, 3, &[3]uint64{1, 2, 0})
	if err != nil {
		t.Fatal(err)
	}
	var parsed Frame
	if err := ParseFrames(frameBytes, func(f Frame) error {
		parsed = f
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if parsed.Type != uint64(FrameAckECN) || parsed.ECN[1] != 2 {
		t.Fatalf("unexpected parsed ACK_ECN: %+v", parsed)
	}
	res, err := r.OnAck(parsed, t0.Add(30*time.Millisecond), true)
	if err != nil {
		t.Fatalf("OnAck failed: %v", err)
	}
	// Packets 0,1,4,5 acked (4 packets); packet 2 lost via PacketThreshold (5-2 >= 3).
	if len(res.Acknowledged) != 4 || len(res.Lost) != 1 || res.Lost[0].Number != 2 {
		t.Fatalf("unexpected gap ACK result: acked=%d lost=%d", len(res.Acknowledged), len(res.Lost))
	}
	// Non-monotonic ECN count disables ECN processing for this space.
	if err := r.OnPacketSent(SentPacket{
		Number: 6, SentAt: t0.Add(6 * time.Millisecond), Bytes: 1200,
		ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 6, Largest: 6}},
		ECN:    [3]uint64{1, 1, 0}, // ect1 decreased from 2 -> 1
	}, t0.Add(35*time.Millisecond), true); err != nil {
		t.Fatalf("OnAck with decreasing ECN failed: %v", err)
	}
	if !r.ecnDisabled {
		t.Fatal("expected decreasing ECN counters to set ecnDisabled=true")
	}
}

func TestStatelessResetDetectionInitialAndRotatedCID(t *testing.T) {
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
		InitialMaxData: 1 << 20, InitialMaxStreamDataBidiLocal: 64 << 10,
		InitialMaxStreamDataBidiRemote: 64 << 10, InitialMaxStreamDataUni: 64 << 10,
		InitialMaxStreamsBidi: 8, InitialMaxStreamsUni: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	core, err := NewConnectionCore(ConnectionCoreConfig{
		Version: Version1, DestinationCIDLength: 8, ActiveConnectionIDLimit: 4, TLS: hs, ReceiveStreams: sm,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()

	// Register a rotated peer CID with a reset token.
	var tok [16]byte
	for i := range tok {
		tok[i] = byte(0xa0 + i)
	}
	core.mu.Lock()
	core.peerCIDs[1] = peerConnectionID{id: []byte{1, 1, 2, 2, 3, 3, 4, 4}, token: tok, hasToken: true}
	core.mu.Unlock()

	nonReset := make([]byte, 32)
	nonReset[0] = 0x40
	if core.CheckStatelessReset(nonReset) {
		t.Fatal("expected random packet not to match stateless reset")
	}
	resetPkt, err := AppendStatelessReset(nil, tok[:], 40)
	if err != nil {
		t.Fatal(err)
	}
	if !core.CheckStatelessReset(resetPkt) {
		t.Fatal("expected CheckStatelessReset to match rotated CID reset token")
	}
	if core.State() != ConnectionStateDraining || core.CloseError() != ErrStatelessReset {
		t.Fatalf("expected Draining + ErrStatelessReset, got state=%v err=%v", core.State(), core.CloseError())
	}
}

func TestMTUProberSteppingAndBlackholeFallback(t *testing.T) {
	prober := NewMTUProber(nil, 1500)
	if prober.CurrentMTU() != DefaultMaxDatagramSize {
		t.Fatalf("expected initial MTU 1200, got %d", prober.CurrentMTU())
	}
	sz, ok := prober.NextProbeSize()
	if !ok || sz != 1350 {
		t.Fatalf("expected first probe 1350, got %d ok=%v", sz, ok)
	}
	prober.OnProbeAcked(sz)
	if prober.CurrentMTU() != 1350 {
		t.Fatalf("expected CurrentMTU 1350, got %d", prober.CurrentMTU())
	}
	// Explicit blackhole fallback drops CurrentMTU back to 1200 and stops probing.
	prober.ForceFallback()
	if prober.CurrentMTU() != DefaultMaxDatagramSize {
		t.Fatalf("expected fallback to 1200, got %d", prober.CurrentMTU())
	}
	if _, ok := prober.NextProbeSize(); ok {
		t.Fatal("expected probing to stop after blackhole fallback")
	}
}

func TestSchedulerPLPMTUDProbeAndRecovery(t *testing.T) {
	cert, err := testSelfSignedCert()
	if err != nil {
		t.Fatal(err)
	}
	tp := DefaultServerTransportParameters()
	tp.OriginalDestinationConnectionID = []byte{1, 2, 3, 4, 5, 6, 7, 8}
	tp.InitialSourceConnectionID = []byte{8, 7, 6, 5, 4, 3, 2, 1}
	tpBytes, _ := AppendTransportParameters(tp)
	hs, err := NewServerTLSHandshake(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, Version1, tpBytes)
	if err != nil {
		t.Fatal(err)
	}
	sm, _ := NewStreamManager(StreamManagerConfig{
		InitialMaxData: 1 << 20, InitialMaxStreamDataBidiLocal: 64 << 10,
		InitialMaxStreamDataBidiRemote: 64 << 10, InitialMaxStreamDataUni: 64 << 10,
		InitialMaxStreamsBidi: 8, InitialMaxStreamsUni: 4,
	})
	core, err := NewConnectionCore(ConnectionCoreConfig{
		Version: Version1, DestinationCIDLength: 8, TLS: hs, ReceiveStreams: sm, MaxDatagramSize: 1500,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	_ = core.InstallInitialKeys(tp.OriginalDestinationConnectionID)
	_, _ = core.Start(t.Context())

	// Install 1-RTT write key & mark core ready so PrepareMTUProbe can build a 1-RTT probe.
	_, appKey, err := InitialKeys(Version1, []byte{9, 9, 9, 9, 9, 9, 9, 9})
	if err != nil {
		t.Fatal(err)
	}
	core.mu.Lock()
	core.ready = true
	core.writeKeys[int(tls.QUICEncryptionLevelApplication)] = appKey
	core.mu.Unlock()

	sched, err := NewPacketScheduler(PacketSchedulerConfig{
		Core:                    core,
		Version:                 Version1,
		DestinationConnectionID: []byte{1, 2, 3, 4, 5, 6, 7, 8},
		SourceConnectionID:      []byte{8, 7, 6, 5, 4, 3, 2, 1},
		MaxPacketSize:           1500,
	})
	if err != nil {
		t.Fatal(err)
	}
	prep, ok, err := sched.PrepareMTUProbe(time.Now())
	if err != nil || !ok || len(prep.Datagram) != 1350 {
		t.Fatalf("expected 1350-byte MTU probe, got len=%d ok=%v err=%v", len(prep.Datagram), ok, err)
	}
	if err := sched.Commit(prep, time.Now()); err != nil {
		t.Fatal(err)
	}
	sched.OnRecovery(RecoveryResult{Acknowledged: []*SentPacket{{Number: prep.Number}}})
	if sched.CurrentMTU() != 1350 {
		t.Fatalf("expected CurrentMTU=1350 after probe ACK, got %d", sched.CurrentMTU())
	}
	// Next probe must advance to 1452 even though CurrentMTU is 1350.
	prep2, ok, err := sched.PrepareMTUProbe(time.Now().Add(100 * time.Millisecond))
	if err != nil || !ok || prep2 == nil || len(prep2.Datagram) != 1452 {
		t.Fatalf("expected 1452-byte MTU probe, got prep=%v ok=%v err=%v", prep2, ok, err)
	}
	if err := sched.Commit(prep2, time.Now()); err != nil {
		t.Fatal(err)
	}
	sched.OnRecovery(RecoveryResult{Acknowledged: []*SentPacket{{Number: prep2.Number}}})
	if sched.CurrentMTU() != 1452 {
		t.Fatalf("expected CurrentMTU=1452 after second probe ACK, got %d", sched.CurrentMTU())
	}
	sched.ResetPLPMTUD()
	if sched.CurrentMTU() != DefaultMaxDatagramSize {
		t.Fatalf("expected CurrentMTU=1200 after ResetPLPMTUD, got %d", sched.CurrentMTU())
	}

	// Simulate mid-connection blackhole: 3 consecutive non-probe large data
	// packet losses force CurrentMTU back to 1200.
	p3, ok, err := sched.PrepareMTUProbe(time.Now().Add(200 * time.Millisecond))
	if err != nil || !ok {
		t.Fatalf("expected 1350 probe after ResetPLPMTUD: ok=%v err=%v", ok, err)
	}
	_ = sched.Commit(p3, time.Now().Add(200*time.Millisecond))
	sched.OnRecovery(RecoveryResult{Acknowledged: []*SentPacket{{Number: p3.Number}}})
	if sched.CurrentMTU() != 1350 {
		t.Fatalf("expected CurrentMTU=1350, got %d", sched.CurrentMTU())
	}
	sched.OnRecovery(RecoveryResult{Lost: []*SentPacket{
		{Number: 100, Bytes: 1350},
		{Number: 101, Bytes: 1350},
		{Number: 102, Bytes: 1350},
	}})
	if sched.CurrentMTU() != DefaultMaxDatagramSize {
		t.Fatalf("expected blackhole fallback to 1200 after 3 large data losses, got %d", sched.CurrentMTU())
	}
}

func TestECNCongestionResponseAndSpaceRecording(t *testing.T) {
	ps := NewPacketNumberSpace(PacketNumberSpaceApplication)
	ps.RecordECN(0x02) // ECT(0)
	ps.RecordECN(0x03) // CE
	ecn := ps.ECN()
	if ecn == nil || ecn[0] != 1 || ecn[2] != 1 {
		t.Fatalf("expected ECT0=1, CE=1, got %+v", ecn)
	}

	r := NewRecovery(DefaultMaxDatagramSize)
	t0 := time.Now()
	for pn := uint64(0); pn < 3; pn++ {
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	cwndBefore := r.state.cwnd
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 0, Largest: 0}},
		ECN:    [3]uint64{1, 0, 0},
	}, t0.Add(10*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	// Increasing CE counter triggers congestion reduction.
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 1, Largest: 1}},
		ECN:    [3]uint64{1, 0, 1},
	}, t0.Add(20*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if r.state.cwnd >= cwndBefore {
		t.Fatalf("expected cwnd reduction on ECN-CE increase: before=%d after=%d", cwndBefore, r.state.cwnd)
	}
	// Reporting more ECN packets than ECT-marked packets sent disables ECN.
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 2, Largest: 2}},
		ECN:    [3]uint64{10, 0, 1},
	}, t0.Add(30*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if !r.ecnDisabled {
		t.Fatal("expected ECN counts > ectSent to set ecnDisabled=true")
	}
	if r.ECNState() != ECNFailed {
		t.Fatalf("expected ECNState=ECNFailed, got %v", r.ECNState())
	}
}

func TestECNLifecycleLateLostACKOnlyNonAdvancingAndPathReset(t *testing.T) {
	r := NewRecovery(DefaultMaxDatagramSize)
	t0 := time.Now()
	if r.ECNState() != ECNTesting {
		t.Fatalf("expected initial ECNState=ECNTesting, got %v", r.ECNState())
	}

	// Send 100 ACK-only packets with ECT(0) so the first ones fall out of the
	// 64-entry untrackedSent ring buffer, plus in-flight packet 100.
	for pn := uint64(0); pn < 100; pn++ {
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 40, ECNCodepoint: 0x02, AckEliciting: false, InFlight: false,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.OnPacketSent(SentPacket{
		Number: 100, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
	}); err != nil {
		t.Fatal(err)
	}
	// Send packets 101..104 so packet 100 is declared lost by packet threshold.
	for pn := uint64(101); pn <= 104; pn++ {
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	res, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 101, Largest: 104}},
		ECN:    [3]uint64{4, 0, 0},
	}, t0.Add(10*time.Millisecond), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Lost) != 1 || res.Lost[0].Number != 100 {
		t.Fatalf("expected packet 100 to be declared lost, got %+v", res.Lost)
	}
	if r.ECNState() != ECNCapable {
		t.Fatalf("expected ECNState=ECNCapable after valid ACK_ECN, got %v", r.ECNState())
	}

	// RFC 9000 §13.4.2.1: a non-advancing ACK with stale/invalid counters must
	// not disable ECN.
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAck), // missing ACK_ECN for pkt 0..9 even though marked
		Ranges: []AckRange{{Smallest: 0, Largest: 9}},
	}, t0.Add(15*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if !r.ECNMarkingEnabled() {
		t.Fatal("non-advancing ACK must not disable ECN validation")
	}

	// Late ACK for previously lost packet 100 plus overwritten ACK-only packets 10..19.
	if err := r.OnPacketSent(SentPacket{
		Number: 105, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
	}); err != nil {
		t.Fatal(err)
	}
	// Newly acked ECT(0): 0..9 (10, from prior non-ECN ACK) + 10..19 (10) + 100 (1) + 105 (1) = 22, so total ECT(0) = 4 + 22 = 26.
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 105, Largest: 105}, {Smallest: 100, Largest: 100}, {Smallest: 10, Largest: 19}},
		ECN:    [3]uint64{26, 0, 0},
	}, t0.Add(20*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if !r.ECNMarkingEnabled() {
		t.Fatal("expected ECN to remain enabled after late ACK of lost and overwritten ACK-only packets")
	}

	// Advancing ACK with insufficient ECN count disables ECN, and ResetPath()
	// re-enters ECNTesting for path revalidation.
	if err := r.OnPacketSent(SentPacket{
		Number: 106, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 106, Largest: 106}},
		ECN:    [3]uint64{26, 0, 0}, // should have increased to 27
	}, t0.Add(30*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if r.ECNMarkingEnabled() || r.ECNState() != ECNFailed {
		t.Fatalf("expected ECNFailed after insufficient advancing ACK_ECN, state=%v", r.ECNState())
	}
	r.ResetPath()
	if !r.ECNMarkingEnabled() || r.ECNState() != ECNTesting {
		t.Fatalf("expected ResetPath to restart ECNTesting, enabled=%v state=%v", r.ECNMarkingEnabled(), r.ECNState())
	}

	// Path startup blackhole: 10 testing ECT packets all lost without ACK_ECN -> ECNFailed.
	r2 := NewRecovery(DefaultMaxDatagramSize)
	for pn := uint64(0); pn < 10; pn++ {
		_ = r2.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
		})
	}
	// Send unmarked packets 10..13 and ACK them so 0..9 are declared lost.
	for pn := uint64(10); pn <= 13; pn++ {
		_ = r2.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 1200, ECNCodepoint: 0, AckEliciting: true, InFlight: true,
		})
	}
	_, _ = r2.OnAck(Frame{
		Type:   uint64(FrameAck),
		Ranges: []AckRange{{Smallest: 10, Largest: 13}},
	}, t0.Add(40*time.Millisecond), true)
	if r2.ECNMarkingEnabled() || r2.ECNState() != ECNFailed {
		t.Fatalf("expected ECN blackhole during testing to transition to ECNFailed, enabled=%v state=%v", r2.ECNMarkingEnabled(), r2.ECNState())
	}
}

func TestMTUProberBinarySearchRefinement(t *testing.T) {
	p := NewMTUProber(nil, 1500)
	// Confirm 1350.
	sz, ok := p.NextProbeSize()
	if !ok || sz != 1350 {
		t.Fatalf("expected first probe 1350, got %d ok=%v", sz, ok)
	}
	p.OnProbeAcked(1350)
	if p.CurrentMTU() != 1350 {
		t.Fatalf("expected CurrentMTU=1350, got %d", p.CurrentMTU())
	}
	// Fail 1452 twice -> should binary search midpoint (1350 + 1451)/2 = 1400,
	// keeping confirmed CurrentMTU=1350.
	sz, ok = p.NextProbeSize()
	if !ok || sz != 1452 {
		t.Fatalf("expected second probe 1452, got %d ok=%v", sz, ok)
	}
	p.OnProbeLost()
	p.OnProbeLost()
	if p.CurrentMTU() != 1350 {
		t.Fatalf("expected CurrentMTU to remain 1350 after 1452 probe loss, got %d", p.CurrentMTU())
	}
	mid, ok := p.NextProbeSize()
	if !ok || mid != 1400 {
		t.Fatalf("expected binary-search midpoint 1400, got %d ok=%v", mid, ok)
	}
	p.OnProbeAcked(mid)
	if p.CurrentMTU() != 1400 {
		t.Fatalf("expected CurrentMTU=1400 after midpoint ACK, got %d", p.CurrentMTU())
	}
	// Next refinement step: (1400 + 1451)/2 = 1425.
	mid2, ok := p.NextProbeSize()
	if !ok || mid2 != 1425 {
		t.Fatalf("expected next binary-search probe 1425, got %d ok=%v", mid2, ok)
	}
}

func TestECNMigrationPreservesBaselinesAndIgnoresOldPathAck(t *testing.T) {
	r := NewRecovery(DefaultMaxDatagramSize)
	t0 := time.Now()
	for pn := uint64(0); pn < 5; pn++ {
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0, Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 0, Largest: 4}},
		ECN:    [3]uint64{5, 0, 0},
	}, t0.Add(10*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if r.ECNState() != ECNCapable {
		t.Fatalf("expected ECNCapable before migration, got %v", r.ECNState())
	}

	// Simulate path migration via ResetPathState: ECN re-enters ECNTesting while
	// preserving largestAcked (4) and cumulative ECN baselines (lastECN=5, ecnSent=5).
	r.ResetPathState(DefaultMaxDatagramSize)
	if !r.ECNMarkingEnabled() || r.ECNState() != ECNTesting {
		t.Fatalf("expected ECNTesting after ResetPathState, enabled=%v state=%v", r.ECNMarkingEnabled(), r.ECNState())
	}

	// Delayed old-path ACK for pn=2 with stale ECN counter (< 5) must NOT
	// advance largestAcked or disable ECN.
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 0, Largest: 2}},
		ECN:    [3]uint64{3, 0, 0},
	}, t0.Add(15*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if !r.ECNMarkingEnabled() || r.ECNState() != ECNTesting {
		t.Fatalf("delayed old-path ACK must not disable ECN or advance state, enabled=%v state=%v", r.ECNMarkingEnabled(), r.ECNState())
	}

	// New-path packet 5 with ECT(0) acknowledged with cumulative ECT(0)=6
	// validates against preserved baseline and promotes ECNTesting -> ECNCapable.
	if err := r.OnPacketSent(SentPacket{
		Number: 5, SentAt: t0.Add(20 * time.Millisecond), Bytes: 1200, ECNCodepoint: 0x02, AckEliciting: true, InFlight: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 5, Largest: 5}},
		ECN:    [3]uint64{6, 0, 0},
	}, t0.Add(30*time.Millisecond), true); err != nil {
		t.Fatal(err)
	}
	if !r.ECNMarkingEnabled() || r.ECNState() != ECNCapable {
		t.Fatalf("expected ECNCapable on new path after valid ACK_ECN, enabled=%v state=%v", r.ECNMarkingEnabled(), r.ECNState())
	}
}
