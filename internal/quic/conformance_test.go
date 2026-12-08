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
		if err := r.OnPacketSent(SentPacket{
			Number: pn, SentAt: t0.Add(time.Duration(pn) * time.Millisecond),
			Bytes: 1200, AckEliciting: true, InFlight: true,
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
	if _, err := r.OnAck(Frame{
		Type:   uint64(FrameAckECN),
		Ranges: []AckRange{{Smallest: 3, Largest: 3}},
		ECN:    [3]uint64{1, 1, 0}, // ect1 decreased from 2 -> 1
	}, t0.Add(35*time.Millisecond), true); err != nil {
		t.Fatalf("OnAck with decreasing ECN failed: %v", err)
	}
	if !r.ecnDisabled {
		t.Fatal("expected decreasing ECN counters to set ecnDisabled=true")
	}
}
