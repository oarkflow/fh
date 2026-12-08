package http3

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/fh/internal/quic"
)

// ClientConfig configures an HTTP/3 client connection.
type ClientConfig struct {
	TLSConfig             *tls.Config
	Version               uint32
	MaxPacketSize         int
	IdleTimeout           time.Duration
	MaxFieldSectionBytes  int
	MaxFrameSize          int
	QPACKMaxTableCapacity uint64
	MaxBufferedConnection int
	MaxTrackedStreams     int
}

// ClientConn is a single multiplexed QUIC + HTTP/3 client connection that
// implements http.RoundTripper.
type ClientConn struct {
	conn   net.PacketConn
	remote net.Addr
	cfg    ClientConfig
	ctx    context.Context
	cancel context.CancelFunc

	core        *quic.ConnectionCore
	sched       *quic.PacketScheduler
	localCID    []byte
	originalCID []byte

	mu               sync.Mutex
	writeMu          sync.Mutex
	qpackFeedbackMu  sync.Mutex
	qpackEncodeMu    sync.Mutex
	started          bool
	closed           bool
	closeErr         error
	switchedCID      bool
	retrySeen        bool
	goawaySeen       bool
	goawayID         uint64
	streams          map[uint64]*clientStreamState
	ctrlRecv         *quic.RecvStream
	qpackEncoder     *QPACKEncoder
	qpackEncoderSend *quic.SendStream
	qpackDecoder     *QPACKDecoder
	qpackDecoderSend *quic.SendStream
	criticalRecv     map[uint64]bool
	serverUniRead    map[uint64]struct{}
	ctrlState        *ControlStreamState
	settingsReady    chan struct{}
	settingsOnce     sync.Once
	wake             chan struct{}
	done             chan struct{}
	closeOnce        sync.Once
	wg               sync.WaitGroup
}

type clientStreamState struct {
	id         uint64
	recv       *quic.RecvStream
	send       *quic.SendStream
	req        *http.Request
	respCh     chan *http.Response
	errCh      chan error
	bodyWriter *io.PipeWriter
	resp       *http.Response
	headers    int
	finished   bool
}

// DialClient opens a UDP socket to addr and completes a QUIC + HTTP/3
// handshake before returning a ready ClientConn.
func DialClient(ctx context.Context, addr string, config ClientConfig) (*ClientConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenPacket("udp", "")
	if err != nil {
		return nil, err
	}
	if config.TLSConfig != nil && config.TLSConfig.ServerName == "" {
		host, _, herr := net.SplitHostPort(addr)
		if herr == nil && host != "" {
			cfgCopy := config.TLSConfig.Clone()
			cfgCopy.ServerName = host
			config.TLSConfig = cfgCopy
		}
	}
	cc, err := NewClientConn(ctx, conn, udpAddr, config)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return cc, nil
}

// NewClientConn runs a QUIC + HTTP/3 client over an existing PacketConn and
// completes the TLS 1.3 handshake before returning.
func NewClientConn(ctx context.Context, conn net.PacketConn, remote net.Addr, config ClientConfig) (*ClientConn, error) {
	if conn == nil || remote == nil || config.TLSConfig == nil {
		return nil, ErrHTTP3Connection
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if config.Version == 0 {
		config.Version = quic.Version1
	}
	if config.Version != quic.Version1 && config.Version != quic.Version2 {
		return nil, quic.ErrUnsupportedVersion
	}
	if config.MaxPacketSize == 0 {
		config.MaxPacketSize = 1500
	}
	if config.MaxPacketSize < quic.DefaultMaxDatagramSize || config.MaxPacketSize > quic.MaxUDPPayloadSize {
		return nil, quic.ErrPacketSize
	}
	if config.IdleTimeout <= 0 {
		config.IdleTimeout = 30 * time.Second
	}
	if config.MaxFieldSectionBytes <= 0 {
		config.MaxFieldSectionBytes = 64 << 10
	}
	if config.MaxFrameSize <= 0 {
		config.MaxFrameSize = 1 << 20
	}
	if config.QPACKMaxTableCapacity == 0 {
		config.QPACKMaxTableCapacity = 4096
	}
	qpackDecoder, err := NewQPACKDecoder(config.QPACKMaxTableCapacity)
	if err != nil {
		return nil, err
	}

	origDCID := make([]byte, 8)
	scid := make([]byte, 8)
	if _, err := rand.Read(origDCID); err != nil {
		return nil, err
	}
	if _, err := rand.Read(scid); err != nil {
		return nil, err
	}
	tp := quic.DefaultServerTransportParameters()
	tp.OriginalDestinationConnectionID = nil
	tp.StatelessResetToken = nil
	tp.DisableActiveMigration = true
	tp.InitialSourceConnectionID = scid
	tp.MaxUDPPayloadSize = uint64(config.MaxPacketSize)
	tp.MaxIdleTimeout = uint64(config.IdleTimeout / time.Millisecond)
	tpBytes, err := quic.AppendTransportParameters(tp)
	if err != nil {
		return nil, err
	}

	tlsCfg := config.TLSConfig.Clone()
	tlsCfg.MinVersion = tls.VersionTLS13
	tlsCfg.NextProtos = []string{"h3"}

	tlsHS, err := quic.NewClientTLSHandshake(tlsCfg, config.Version, tpBytes)
	if err != nil {
		return nil, err
	}
	streams, err := quic.NewStreamManager(quic.StreamManagerConfig{
		IsClient:                       true,
		InitialMaxData:                 tp.InitialMaxData,
		InitialMaxStreamDataBidiLocal:  tp.InitialMaxStreamDataBidiLocal,
		InitialMaxStreamDataBidiRemote: tp.InitialMaxStreamDataBidiRemote,
		InitialMaxStreamDataUni:        tp.InitialMaxStreamDataUni,
		InitialMaxStreamsBidi:          tp.InitialMaxStreamsBidi,
		InitialMaxStreamsUni:           tp.InitialMaxStreamsUni,
		MaxBufferedConnection:          config.MaxBufferedConnection,
		MaxTrackedStreams:              config.MaxTrackedStreams,
	})
	if err != nil {
		_ = tlsHS.Close()
		return nil, err
	}
	core, err := quic.NewConnectionCore(quic.ConnectionCoreConfig{
		Version:                 config.Version,
		DestinationCIDLength:    len(scid),
		ActiveConnectionIDLimit: tp.ActiveConnectionIDLimit,
		TLS:                     tlsHS,
		ReceiveStreams:          streams,
		MaxDatagramSize:         config.MaxPacketSize,
	})
	if err != nil {
		_ = tlsHS.Close()
		return nil, err
	}
	if err := core.InstallInitialKeys(origDCID); err != nil {
		_ = core.Close()
		return nil, err
	}
	sched, err := quic.NewPacketScheduler(quic.PacketSchedulerConfig{
		Core:                    core,
		Version:                 config.Version,
		DestinationConnectionID: origDCID,
		SourceConnectionID:      scid,
		MaxPacketSize:           config.MaxPacketSize,
	})
	if err != nil {
		_ = core.Close()
		return nil, err
	}

	connCtx, connCancel := context.WithCancel(context.Background())
	cc := &ClientConn{
		conn:          conn,
		remote:        remote,
		cfg:           config,
		ctx:           connCtx,
		cancel:        connCancel,
		core:          core,
		sched:         sched,
		qpackDecoder:  qpackDecoder,
		localCID:      append([]byte(nil), scid...),
		originalCID:   append([]byte(nil), origDCID...),
		streams:       make(map[uint64]*clientStreamState),
		criticalRecv:  make(map[uint64]bool),
		serverUniRead: make(map[uint64]struct{}),
		ctrlState:     &ControlStreamState{PeerIsClient: false},
		settingsReady: make(chan struct{}),
		wake:          make(chan struct{}, 1),
		done:          make(chan struct{}),
	}
	if _, err := core.Start(ctx); err != nil {
		_ = core.Close()
		return nil, err
	}

	cc.wg.Add(2)
	go cc.readLoop()
	go cc.writeLoop()

	// Wait for handshake completion.
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !core.Ready() {
		select {
		case <-ctx.Done():
			_ = cc.Close()
			return nil, ctx.Err()
		case <-cc.done:
			_ = cc.Close()
			if cc.closeErr != nil {
				return nil, cc.closeErr
			}
			return nil, ErrHTTP3Connection
		case <-ticker.C:
		}
	}

	// Open client HTTP/3 control stream and send SETTINGS.
	_, ctrlSend, err := core.OpenUnidirectionalStream(0)
	if err != nil {
		_ = cc.Close()
		return nil, err
	}
	ctrlTyp, err := quic.AppendVarint(nil, StreamControl)
	if err != nil {
		_ = cc.Close()
		return nil, err
	}
	settingsPkt, err := AppendSettings(Settings{
		QPACKMaxTableCapacity: config.QPACKMaxTableCapacity,
		MaxFieldSectionSize:   uint64(config.MaxFieldSectionBytes),
	})
	if err != nil {
		_ = cc.Close()
		return nil, err
	}
	if _, err := ctrlSend.Write(append(ctrlTyp, settingsPkt...)); err != nil {
		_ = cc.Close()
		return nil, err
	}
	for _, streamType := range []uint64{StreamQPACKEncoder, StreamQPACKDecoder} {
		_, stream, openErr := core.OpenUnidirectionalStream(0)
		if openErr != nil {
			_ = cc.Close()
			return nil, openErr
		}
		typ, typeErr := quic.AppendVarint(nil, streamType)
		if typeErr != nil {
			_ = cc.Close()
			return nil, typeErr
		}
		if _, writeErr := stream.Write(typ); writeErr != nil {
			_ = cc.Close()
			return nil, writeErr
		}
		if streamType == StreamQPACKEncoder {
			cc.qpackEncoderSend = stream
		} else {
			cc.qpackDecoderSend = stream
		}
	}
	cc.notifyWrite()
	select {
	case <-cc.settingsReady:
	case <-ctx.Done():
		_ = cc.Close()
		return nil, ctx.Err()
	case <-cc.done:
		_ = cc.Close()
		return nil, ErrHTTP3Connection
	}
	peerSettings := cc.ctrlState.Settings
	encoderCapacity := peerSettings.QPACKMaxTableCapacity
	if encoderCapacity > MaxQPACKDynamicCapacity {
		encoderCapacity = MaxQPACKDynamicCapacity
	}
	cc.qpackEncoder, err = NewQPACKEncoder(encoderCapacity)
	if err != nil {
		_ = cc.Close()
		return nil, err
	}
	return cc, nil
}

func (cc *ClientConn) notifyWrite() {
	select {
	case cc.wake <- struct{}{}:
	default:
	}
}

func (cc *ClientConn) readLoop() {
	defer cc.wg.Done()
	buf := make([]byte, quic.MaxUDPPayloadSize+1)
	for {
		select {
		case <-cc.done:
			return
		default:
		}
		n, addr, err := cc.conn.ReadFrom(buf)
		if err != nil {
			cc.fail(err)
			return
		}
		if n == 0 || n > cc.cfg.MaxPacketSize || addr == nil || addr.String() != cc.remote.String() {
			continue
		}
		pkt := buf[:n]
		var firstHeader quic.PacketHeader
		if pkt[0]&0x80 != 0 {
			firstHeader, _ = quic.ParsePacketHeader(pkt)
		}
		result, events, perr := cc.core.ProcessDatagram(pkt, time.Now())
		if perr != nil && errors.Is(perr, quic.ErrAuthenticatedPacket) {
			cc.failQUIC(perr)
			return
		}
		for _, unprotected := range result.Unprotected {
			switch unprotected.Type {
			case quic.PacketRetry:
				if err := cc.handleRetry(unprotected, pkt); err != nil {
					cc.fail(err)
					return
				}
			case quic.PacketVersionNegotiation:
				if !containsVersion(unprotected.SupportedVersions, cc.cfg.Version) {
					cc.fail(quic.ErrUnsupportedVersion)
					return
				}
			}
		}
		if closeErr := cc.core.CloseError(); closeErr != nil {
			cc.fail(closeErr)
			return
		}
		cc.mu.Lock()
		switched := cc.switchedCID
		cc.mu.Unlock()
		if !switched && firstHeader.Type == quic.PacketInitial &&
			bytes.Equal(firstHeader.DestinationConnectionID, cc.localCID) &&
			len(firstHeader.SourceConnectionID) > 0 && containsPacketType(result.AuthenticatedTypes, quic.PacketInitial) {
			cc.writeMu.Lock()
			cc.mu.Lock()
			switched = cc.switchedCID
			cc.mu.Unlock()
			if !switched {
				cc.sched.SetDestinationConnectionID(firstHeader.SourceConnectionID)
				cc.mu.Lock()
				cc.switchedCID = true
				cc.mu.Unlock()
			}
			cc.writeMu.Unlock()
		}
		for _, ev := range events {
			if ev.Kind == quic.ConnectionStreamData || ev.Kind == quic.ConnectionStreamReset {
				cc.dispatchStreamEvent(ev)
			} else if ev.Kind == quic.ConnectionFrameReceived && ev.Frame.Type == uint64(quic.FramePathChallenge) {
				if len(ev.Frame.Data) == 8 {
					var challenge [8]byte
					copy(challenge[:], ev.Frame.Data)
					wire, frameErr := quic.AppendPathFrame(nil, quic.FramePathResponse, challenge)
					if frameErr != nil || cc.sendPathFrame(wire) != nil {
						if frameErr != nil {
							cc.fail(frameErr)
						} else {
							cc.fail(ErrHTTP3Connection)
						}
						return
					}
				}
			}
		}
		cc.notifyWrite()
	}
}

func (cc *ClientConn) handleRetry(header quic.PacketHeader, packet []byte) error {
	if header.Version != cc.cfg.Version || !bytes.Equal(header.DestinationConnectionID, cc.localCID) ||
		len(header.SourceConnectionID) == 0 || bytes.Equal(header.SourceConnectionID, cc.originalCID) ||
		header.PayloadLength <= 0 || header.PacketLength != len(packet) || len(packet) < 16 {
		return nil // Invalid Retry packets are discarded, as required by QUIC.
	}
	tag := packet[len(packet)-16:]
	if !quic.ValidateRetryIntegrity(header.Version, cc.originalCID, packet[:len(packet)-16], tag) {
		return nil
	}
	tokenEnd := header.PayloadOffset + header.PayloadLength
	if tokenEnd != len(packet)-16 || header.PayloadOffset < 0 || tokenEnd < header.PayloadOffset {
		return nil
	}
	token := packet[header.PayloadOffset:tokenEnd]
	if len(token) == 0 {
		return nil
	}
	cc.writeMu.Lock()
	defer cc.writeMu.Unlock()
	cc.mu.Lock()
	if cc.retrySeen || cc.switchedCID || cc.closed {
		cc.mu.Unlock()
		return nil
	}
	cc.mu.Unlock()
	if err := cc.sched.ApplyRetry(header.SourceConnectionID, token); err != nil {
		return err
	}
	if err := cc.core.ApplyRetry(header.SourceConnectionID); err != nil {
		return err
	}
	cc.mu.Lock()
	cc.retrySeen = true
	cc.mu.Unlock()
	cc.notifyWrite()
	return nil
}

func containsVersion(versions []uint32, want uint32) bool {
	for _, version := range versions {
		if version == want {
			return true
		}
	}
	return false
}

func containsPacketType(types []quic.PacketType, want quic.PacketType) bool {
	for _, typ := range types {
		if typ == want {
			return true
		}
	}
	return false
}

func (cc *ClientConn) writeLoop() {
	defer cc.wg.Done()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		cc.flushOutbound()
		deadline, _, hasDeadline := cc.core.NextLossDetectionTimeout()
		if pacingDelay := cc.core.PacingDelay(time.Now()); pacingDelay > 0 {
			pacingDeadline := time.Now().Add(pacingDelay)
			if !hasDeadline || pacingDeadline.Before(deadline) {
				deadline, hasDeadline = pacingDeadline, true
			}
		}
		var timerC <-chan time.Time
		if hasDeadline {
			d := time.Until(deadline)
			if d < 0 {
				d = 0
			}
			timer.Reset(d)
			timerC = timer.C
		}
		select {
		case <-cc.done:
			return
		case <-cc.wake:
		case <-timerC:
			timeout, _, fired, err := cc.core.HandleLossDetectionTimeout(time.Now())
			if err != nil {
				cc.fail(err)
				return
			}
			if fired && timeout.Kind == quic.RecoveryTimeoutPTO {
				if err := cc.sendProbe(timeout.Space); err != nil {
					cc.fail(err)
					return
				}
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

func (cc *ClientConn) flushOutbound() {
	cc.writeMu.Lock()
	defer cc.writeMu.Unlock()
	for i := 0; i < 16; i++ {
		prep, ok, err := cc.sched.PrepareCoalesced(time.Now())
		if err != nil {
			cc.fail(err)
			return
		}
		if !ok {
			return
		}
		if prep.AckEliciting() && cc.core.PacingDelay(time.Now()) > 0 {
			_ = cc.sched.AbandonUnsent(prep)
			return
		}
		n, werr := cc.conn.WriteTo(prep.Datagram, cc.remote)
		if werr != nil || n != len(prep.Datagram) {
			_ = cc.sched.Abandon(prep)
			if werr == nil {
				werr = io.ErrShortWrite
			}
			cc.fail(werr)
			return
		}
		if err := cc.sched.Commit(prep, time.Now()); err != nil {
			cc.fail(err)
			return
		}
	}
	cc.notifyWrite()
}

func (cc *ClientConn) sendProbe(space quic.PacketNumberSpaceKind) error {
	cc.writeMu.Lock()
	defer cc.writeMu.Unlock()
	if err := cc.core.QueueProbe(space); err != nil {
		return err
	}
	prep, ok, err := cc.sched.PrepareProbe(space, time.Now())
	if err != nil || !ok {
		return err
	}
	n, err := cc.conn.WriteTo(prep.Datagram, cc.remote)
	if err != nil || n != len(prep.Datagram) {
		_ = cc.sched.Abandon(prep)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	return cc.sched.Commit(prep, time.Now())
}

func (cc *ClientConn) sendPathFrame(frame []byte) error {
	cc.writeMu.Lock()
	defer cc.writeMu.Unlock()
	prepared, ok, err := cc.sched.PreparePathPacket(frame, time.Now())
	if err != nil || !ok {
		return err
	}
	n, err := cc.conn.WriteTo(prepared.Datagram, cc.remote)
	if err != nil || n != len(prepared.Datagram) {
		_ = cc.sched.Abandon(prepared)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	return cc.sched.Commit(prepared, time.Now())
}

func (cc *ClientConn) dispatchStreamEvent(ev quic.ConnectionEvent) {
	if ev.StreamID&0x03 == 3 {
		cc.mu.Lock()
		_, started := cc.serverUniRead[ev.StreamID]
		if !started {
			cc.serverUniRead[ev.StreamID] = struct{}{}
		}
		cc.mu.Unlock()
		if !started && ev.Stream != nil {
			go cc.readServerUni(ev.Stream)
		}
		return
	}
	cc.mu.Lock()
	st := cc.streams[ev.StreamID]
	cc.mu.Unlock()
	if st == nil {
		// The caller may have abandoned the body and removed its request state
		// while QUIC was still draining in-flight response bytes. Retire that
		// receive stream when a later FIN or RESET establishes final size.
		if ev.Stream != nil && ev.Stream.Stopped() && ev.Stream.FinalSizeKnown() && cc.core.RetireStream(ev.StreamID) {
			cc.notifyWrite()
		}
		return
	}
}

func (cc *ClientConn) readServerUni(stream *quic.RecvStream) {
	typ, err := readQUICVarint(stream)
	if err != nil {
		if cc.done != nil {
			select {
			case <-cc.done:
				return
			default:
			}
		}
		cc.failHTTP3(fmt.Errorf("%w: missing server unidirectional stream type", ErrHTTP3Connection))
		return
	}
	if typ == StreamControl || typ == StreamQPACKEncoder || typ == StreamQPACKDecoder {
		cc.mu.Lock()
		already := cc.criticalRecv[typ]
		if !already {
			cc.criticalRecv[typ] = true
			if typ == StreamControl {
				cc.ctrlRecv = stream
			}
		}
		cc.mu.Unlock()
		if already {
			cc.failHTTP3(ErrDuplicateControl)
			return
		}
	}
	if typ == StreamQPACKEncoder {
		if err := cc.readQPACKEncoderStream(stream); err != nil && !isClosed(cc.done) {
			cc.failHTTP3(err)
		}
		return
	}
	if typ == StreamQPACKDecoder {
		if err := cc.readQPACKDecoderStream(stream); err != nil && !isClosed(cc.done) {
			cc.failHTTP3(err)
		}
		return
	}
	if typ == StreamPush {
		// The client does not advertise MAX_PUSH_ID or accept server push. A
		// received push stream therefore has no authorized push ID and is a
		// connection-level H3_ID_ERROR, not an ignorable unknown stream type.
		cc.failHTTP3(ErrHTTP3ID)
		return
	}
	if typ != StreamControl {
		buf := make([]byte, 4096)
		for {
			if _, rerr := stream.Read(buf); rerr != nil {
				return
			}
		}
	}
	dec := NewFrameDecoder(uint64(cc.cfg.MaxFrameSize))
	buf := make([]byte, 16<<10)
	for {
		n, rerr := stream.Read(buf)
		if n > 0 {
			if ferr := dec.Feed(buf[:n], func(f Frame) error {
				settings, herr := cc.ctrlState.HandleFrame(f)
				if herr != nil {
					return herr
				}
				if settings != nil {
					cc.settingsOnce.Do(func() { close(cc.settingsReady) })
				}
				if f.Type == FrameGoAway {
					if id, _, verr := quic.ReadVarint(f.Payload); verr == nil {
						cc.mu.Lock()
						cc.goawaySeen = true
						cc.goawayID = id
						cc.mu.Unlock()
					}
				}
				return nil
			}); ferr != nil {
				cc.failHTTP3(ferr)
				return
			}
		}
		if rerr != nil {
			if !isClosed(cc.done) {
				if errors.Is(rerr, io.EOF) {
					cc.failHTTP3(ErrCriticalStream)
				} else {
					cc.failHTTP3(rerr)
				}
			}
			return
		}
	}
}

func (cc *ClientConn) readQPACKEncoderStream(stream *quic.RecvStream) error {
	buf := make([]byte, 16<<10)
	for {
		n, err := stream.Read(buf)
		if n > 0 {
			inserted, decodeErr := cc.qpackDecoder.FeedEncoderStream(buf[:n])
			if decodeErr != nil {
				return decodeErr
			}
			_, _ = cc.core.QueueReceiveFlowControlUpdates()
			cc.notifyWrite()
			if inserted != 0 {
				feedback, appendErr := appendQPACKInsertCountIncrement(nil, inserted)
				if appendErr != nil {
					return appendErr
				}
				if writeErr := cc.writeQPACKFeedback(feedback); writeErr != nil {
					return writeErr
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && isClosed(cc.done) {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return ErrCriticalStream
			}
			return err
		}
	}
}

func (cc *ClientConn) readQPACKDecoderStream(stream *quic.RecvStream) error {
	buf := make([]byte, 16<<10)
	for {
		n, err := stream.Read(buf)
		if n > 0 {
			if cc.qpackEncoder == nil {
				return ErrQPACKDecoderStream
			}
			if decodeErr := cc.qpackEncoder.FeedDecoderStream(buf[:n]); decodeErr != nil {
				return decodeErr
			}
			_, _ = cc.core.QueueReceiveFlowControlUpdates()
			cc.notifyWrite()
		}
		if err != nil {
			if errors.Is(err, io.EOF) && isClosed(cc.done) {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return ErrCriticalStream
			}
			return err
		}
	}
}

func (cc *ClientConn) acknowledgeQPACKSection(streamID uint64) error {
	feedback, err := appendQPACKSectionAcknowledgment(nil, streamID)
	if err != nil {
		return err
	}
	return cc.writeQPACKFeedback(feedback)
}

func (cc *ClientConn) cancelQPACKStream(streamID uint64) error {
	if streamID > quic.MaxVarint || streamID&0x03 != 0 {
		return ErrQPACKDecoderStream
	}
	feedback, err := appendQPACKStreamCancellation(nil, streamID)
	if err != nil {
		return err
	}
	return cc.writeQPACKFeedback(feedback)
}

func (cc *ClientConn) writeQPACKFeedback(wire []byte) error {
	cc.qpackFeedbackMu.Lock()
	defer cc.qpackFeedbackMu.Unlock()
	cc.mu.Lock()
	stream := cc.qpackDecoderSend
	closed := cc.closed
	cc.mu.Unlock()
	if closed || stream == nil {
		return ErrHTTP3Connection
	}
	if err := writeQUICStream(cc.ctx, stream, wire); err != nil {
		return err
	}
	cc.notifyWrite()
	return nil
}

func isClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return true
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// RoundTrip implements http.RoundTripper over HTTP/3.
func (cc *ClientConn) RoundTrip(req *http.Request) (*http.Response, error) {
	if cc == nil || req == nil {
		return nil, ErrHTTP3Connection
	}
	cc.mu.Lock()
	if cc.closed || cc.goawaySeen {
		cc.mu.Unlock()
		return nil, ErrHTTP3Connection
	}
	cc.mu.Unlock()
	if cc.qpackEncoder == nil || cc.qpackEncoderSend == nil {
		return nil, ErrHTTP3Connection
	}

	streamID, recv, send, err := cc.core.OpenBidirectionalStream(0)
	if err != nil {
		return nil, err
	}
	st := &clientStreamState{
		id:     streamID,
		recv:   recv,
		send:   send,
		req:    req,
		respCh: make(chan *http.Response, 1),
		errCh:  make(chan error, 1),
	}
	cc.mu.Lock()
	cc.streams[streamID] = st
	cc.mu.Unlock()
	uploadCtx, uploadCancel := context.WithCancel(req.Context())
	defer uploadCancel()
	var bodyCloseOnce sync.Once
	closeRequestBody := func() {
		if req.Body != nil {
			bodyCloseOnce.Do(func() { _ = req.Body.Close() })
		}
	}
	if req.Body != nil {
		defer closeRequestBody()
	}

	abortRequest := func(err error) (*http.Response, error) {
		uploadCancel()
		_ = send.Abort(ErrorRequestCancelled)
		_ = cc.core.StopReceivingStream(streamID, ErrorRequestCancelled)
		cc.notifyWrite()
		return nil, err
	}
	go cc.readResponseStream(st)

	// Encode and write request HEADERS + optional DATA + FIN.
	scheme := "https"
	if req.URL != nil && req.URL.Scheme != "" {
		scheme = req.URL.Scheme
	}
	host := req.Host
	if host == "" && req.URL != nil {
		host = req.URL.Host
	}
	path := "/"
	if req.URL != nil {
		path = req.URL.RequestURI()
		if path == "" {
			path = "/"
		}
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	fields := make([]Field, 0, 4+len(req.Header))
	fields = append(fields,
		Field{Name: ":method", Value: method},
		Field{Name: ":scheme", Value: scheme},
		Field{Name: ":authority", Value: host},
		Field{Name: ":path", Value: path},
	)
	for name, values := range req.Header {
		lower := strings.ToLower(name)
		switch lower {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade":
			continue
		}
		for _, val := range values {
			if lower == "te" && !strings.EqualFold(strings.TrimSpace(val), "trailers") {
				return abortRequest(ErrMalformedRequest)
			}
			fields = append(fields, Field{Name: lower, Value: val})
		}
	}
	cc.qpackEncodeMu.Lock()
	maxFieldBytes := cc.cfg.MaxFieldSectionBytes
	peerFieldLimit := cc.ctrlState.Settings.MaxFieldSectionSize
	if peerFieldLimit != 0 && peerFieldLimit < uint64(maxFieldBytes) {
		maxFieldBytes = int(peerFieldLimit)
	}
	instructions, section, err := cc.qpackEncoder.Encode(streamID, fields, maxFieldBytes)
	if err != nil {
		cc.qpackEncodeMu.Unlock()
		return abortRequest(err)
	}
	if len(instructions) != 0 {
		if err := writeQUICStream(cc.ctx, cc.qpackEncoderSend, instructions); err != nil {
			cc.qpackEncodeMu.Unlock()
			cc.fail(err)
			return nil, err
		}
		cc.notifyWrite()
	}
	if err := req.Context().Err(); err != nil {
		cc.qpackEncoder.DiscardPendingSection(streamID)
		cc.qpackEncodeMu.Unlock()
		return abortRequest(err)
	}
	hdrFrame, err := AppendFrame(nil, FrameHeaders, section)
	if err != nil {
		cc.qpackEncoder.DiscardPendingSection(streamID)
		cc.qpackEncodeMu.Unlock()
		return abortRequest(err)
	}
	n, writeErr := send.WriteContext(req.Context(), hdrFrame)
	if writeErr != nil {
		if n == 0 {
			cc.qpackEncoder.DiscardPendingSection(streamID)
		}
		cc.qpackEncodeMu.Unlock()
		return abortRequest(writeErr)
	}
	cc.qpackEncodeMu.Unlock()
	cc.notifyWrite()

	uploadDone := make(chan error, 1)
	go func() {
		if req.Body != nil {
			buf := make([]byte, 16<<10)
			for {
				if err := uploadCtx.Err(); err != nil {
					uploadDone <- err
					return
				}
				n, readErr := req.Body.Read(buf)
				if n > 0 {
					frame, frameErr := AppendFrame(nil, FrameData, buf[:n])
					if frameErr != nil {
						uploadDone <- frameErr
						return
					}
					if _, writeErr := send.WriteContext(uploadCtx, frame); writeErr != nil {
						uploadDone <- writeErr
						return
					}
					cc.notifyWrite()
				}
				if readErr == io.EOF {
					break
				}
				if readErr != nil {
					uploadDone <- readErr
					return
				}
			}
		}
		if err := send.CloseWrite(); err != nil {
			uploadDone <- err
			return
		}
		cc.notifyWrite()
		uploadDone <- nil
	}()

	var uploadErrCh <-chan error = uploadDone
	for {
		select {
		case resp := <-st.respCh:
			if uploadErrCh != nil { // A final response can arrive before the request body has finished
				// uploading. Cancel only the send half; keep reading the response.
				uploadCancel()
				closeRequestBody()
				_ = send.Abort(ErrorRequestCancelled)
				cc.notifyWrite()
			}
			return resp, nil
		case err := <-st.errCh:
			return nil, err
		case uploadErr := <-uploadErrCh:
			uploadErrCh = nil
			if uploadErr != nil {
				return abortRequest(uploadErr)
			}
		case <-req.Context().Done():
			uploadCancel()
			_ = send.Abort(ErrorRequestCancelled)
			_ = cc.core.StopReceivingStream(streamID, ErrorRequestCancelled)
			cc.notifyWrite()
			return nil, req.Context().Err()
		case <-cc.done:
			uploadCancel()
			closeRequestBody()
			return nil, ErrHTTP3Connection
		}
	}
}

func (cc *ClientConn) readResponseStream(st *clientStreamState) {
	var qpackCancelOnce sync.Once
	cancelQPACK := func() {
		qpackCancelOnce.Do(func() { _ = cc.cancelQPACKStream(st.id) })
	}
	streamComplete := false
	stopErrorCode := ErrorMessage
	defer func() {
		if !streamComplete {
			cancelQPACK()
			// If the response body was abandoned or its HTTP/3 framing failed,
			// stop accepting more bytes on the QUIC stream. StopReceivingStream
			// is a no-op once the peer's final size is known or a reset/stop has
			// already completed the receive side.
			if err := cc.core.StopReceivingStream(st.id, stopErrorCode); err == nil {
				cc.notifyWrite()
			}
		}
		cc.mu.Lock()
		delete(cc.streams, st.id)
		cc.mu.Unlock()
		cc.core.RetireStream(st.id)
	}()

	dec := NewFrameDecoder(uint64(cc.cfg.MaxFrameSize))
	buf := make([]byte, 16<<10)
	pr, pw := io.Pipe()
	st.bodyWriter = pw
	sentResp := false
	var contentLength int64
	var hasContentLength bool
	var bodyBytes int64
	var haveTrailers bool
	var bodyForbidden bool

	for {
		n, rerr := st.recv.Read(buf)
		if n > 0 {
			_, _ = cc.core.QueueReceiveFlowControlUpdates()
			cc.notifyWrite()
			if ferr := dec.Feed(buf[:n], func(f Frame) error {
				switch f.Type {
				case FramePushPromise:
					// This client never sends MAX_PUSH_ID, so every server push ID
					// is unauthorized. Validate the frame's required ID and field
					// section prefix before reporting the connection-level ID error.
					_, rest, err := quic.ReadVarint(f.Payload)
					if err != nil || len(rest) < 2 {
						return ErrMalformedFrame
					}
					return ErrHTTP3ID
				case FrameCancelPush, FrameSettings, FrameGoAway, FrameMaxPushID,
					FramePriorityUpdateRequest, FramePriorityUpdatePush:
					return ErrUnexpectedFrame
				case FrameHeaders:
					if haveTrailers {
						return ErrUnexpectedFrame
					}
					fields, derr := DecodeFieldSectionWithDecoder(f.Payload, cc.cfg.MaxFieldSectionBytes, 128, cc.qpackDecoder)
					if derr != nil {
						return derr
					}
					encodedRIC, _, qpackErr := readPrefixInt(f.Payload, 8)
					if qpackErr != nil {
						return ErrQPACK
					}
					if encodedRIC != 0 {
						if err := cc.acknowledgeQPACKSection(st.id); err != nil {
							return err
						}
					}
					if st.headers == 0 {
						statusCode := 0
						regularSeen := false
						var responseLength int64
						hasResponseLength := false
						hdr := make(http.Header)
						for _, fld := range fields {
							if !validFieldValue(fld.Value) {
								return ErrMalformedFrame
							}
							if fld.Name == ":status" {
								if statusCode != 0 || regularSeen || len(fld.Value) != 3 {
									return ErrMalformedFrame
								}
								for i := range fld.Value {
									if fld.Value[i] < '0' || fld.Value[i] > '9' {
										return ErrMalformedFrame
									}
								}
								code, cerr := strconv.Atoi(fld.Value)
								if cerr != nil {
									return ErrMalformedFrame
								}
								statusCode = code
								continue
							}
							if strings.HasPrefix(fld.Name, ":") {
								return ErrMalformedFrame
							}
							regularSeen = true
							switch fld.Name {
							case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade", "te":
								return ErrMalformedFrame
							}
							if fld.Name == "content-length" {
								length, lerr := parseContentLength(fld.Value)
								if lerr != nil || hasResponseLength && responseLength != length {
									return ErrMalformedFrame
								}
								responseLength, hasResponseLength = length, true
							}
							hdr.Add(http.CanonicalHeaderKey(fld.Name), fld.Value)
						}
						if statusCode < 100 || statusCode > 599 || statusCode == 101 {
							return ErrMalformedFrame
						}
						bodyForbiddenResponse := st.req.Method == http.MethodHead || statusCode == http.StatusNoContent ||
							statusCode == http.StatusResetContent || statusCode == http.StatusNotModified
						responseContentLength := int64(-1)
						if hasResponseLength {
							responseContentLength = responseLength
						} else if bodyForbiddenResponse {
							responseContentLength = 0
						}
						resp := &http.Response{
							StatusCode:    statusCode,
							Status:        fmt.Sprintf("%d %s", statusCode, http.StatusText(statusCode)),
							Proto:         "HTTP/3.0",
							ProtoMajor:    3,
							ProtoMinor:    0,
							ContentLength: responseContentLength,
							Header:        hdr,
							Body:          pr,
							Trailer:       make(http.Header),
							Request:       st.req,
						}
						if statusCode >= 200 {
							st.resp = resp
							st.headers++
							contentLength, hasContentLength = responseLength, hasResponseLength
							bodyForbidden = bodyForbiddenResponse
							sentResp = true
							st.respCh <- resp
						}
					} else if st.resp != nil {
						if err := validateTrailers(fields); err != nil {
							return err
						}
						haveTrailers = true
						for _, fld := range fields {
							st.resp.Trailer.Add(http.CanonicalHeaderKey(fld.Name), fld.Value)
						}
						st.headers++
					}
				case FrameData:
					if st.resp == nil || bodyForbidden || haveTrailers || int64(len(f.Payload)) > int64(^uint64(0)>>1)-bodyBytes ||
						hasContentLength && int64(len(f.Payload)) > contentLength-bodyBytes {
						return ErrUnexpectedFrame
					}
					bodyBytes += int64(len(f.Payload))
					if _, werr := pw.Write(bytes.Clone(f.Payload)); werr != nil {
						return werr
					}
				}
				return nil
			}); ferr != nil {
				if errors.Is(ferr, io.ErrClosedPipe) {
					// The caller closed Response.Body while this reader was
					// forwarding DATA through the pipe.
					stopErrorCode = ErrorRequestCancelled
				}
				_ = pw.CloseWithError(ferr)
				if errors.Is(ferr, ErrQPACK) || errors.Is(ferr, ErrQPACKBlocked) {
					// QPACK decompression failures are connection errors, not
					// response-stream errors. Terminate the client connection so
					// no other stream continues on invalid compression state.
					if !sentResp {
						st.errCh <- ferr
					}
					cc.failHTTP3(ferr)
					return
				}
				if !sentResp {
					st.errCh <- ferr
				}
				return
			}
		}
		if rerr == io.EOF {
			if err := dec.Finish(); err != nil {
				_ = pw.CloseWithError(err)
				if !sentResp {
					st.errCh <- err
				}
				return
			}
			if hasContentLength && !bodyForbidden && bodyBytes != contentLength {
				_ = pw.CloseWithError(ErrRequestContentLength)
				if !sentResp {
					st.errCh <- ErrRequestContentLength
				}
				return
			}
			streamComplete = true
			_ = pw.Close()
			if !sentResp {
				st.errCh <- io.ErrUnexpectedEOF
			}
			return
		}
		if rerr != nil {
			_ = pw.CloseWithError(rerr)
			if !sentResp {
				st.errCh <- rerr
			}
			return
		}
	}
}

func (cc *ClientConn) fail(err error) {
	cc.mu.Lock()
	if cc.closeErr == nil {
		cc.closeErr = err
	}
	cc.mu.Unlock()
	cc.shutdown()
}

// failQUIC sends a transport CONNECTION_CLOSE when an authenticated packet
// violates QUIC before shutting down the client connection.
func (cc *ClientConn) failQUIC(err error) {
	if cc == nil || err == nil {
		return
	}
	cc.writeMu.Lock()
	cc.mu.Lock()
	if cc.closed {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return
	}
	if cc.closeErr == nil {
		cc.closeErr = err
	}
	cc.mu.Unlock()

	if frame, closeErr := cc.core.CloseWithError(false, quic.TransportErrorCodeFor(err), 0, err.Error(), time.Now()); closeErr == nil {
		if packet, packetErr := cc.sched.PrepareClosePacket(frame); packetErr == nil {
			_, _ = cc.conn.WriteTo(packet, cc.remote)
		}
	}
	cc.writeMu.Unlock()
	cc.shutdown()
}

// failHTTP3 sends an application CONNECTION_CLOSE before dropping the client
// socket. HTTP/3 connection errors only occur after the handshake has
// installed application keys.
func (cc *ClientConn) failHTTP3(err error) {
	if cc == nil || err == nil {
		return
	}
	cc.writeMu.Lock()
	cc.mu.Lock()
	if cc.closed {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return
	}
	if cc.closeErr == nil {
		cc.closeErr = err
	}
	cc.mu.Unlock()

	if frame, closeErr := cc.core.CloseWithError(true, ErrorCodeFor(err), 0, err.Error(), time.Now()); closeErr == nil {
		if packet, packetErr := cc.sched.PrepareClosePacket(frame); packetErr == nil {
			_, _ = cc.conn.WriteTo(packet, cc.remote)
		}
	}
	cc.writeMu.Unlock()
	cc.shutdown()
}

func (cc *ClientConn) shutdown() {
	cc.closeOnce.Do(func() {
		cc.mu.Lock()
		cc.closed = true
		cc.mu.Unlock()
		if cc.cancel != nil {
			cc.cancel()
		}
		close(cc.done)
		_ = cc.core.Close()
		_ = cc.conn.Close()
	})
}

// Close closes the HTTP/3 client connection and its underlying PacketConn.
func (cc *ClientConn) Close() error {
	if cc == nil {
		return nil
	}
	cc.shutdown()
	cc.wg.Wait()
	return nil
}

var _ http.RoundTripper = (*ClientConn)(nil)

// ClientPool is a concurrency-safe HTTP/3 http.RoundTripper that pools and
// reuses ClientConn connections per authority (host:port).
type ClientPool struct {
	Config ClientConfig

	mu    sync.Mutex
	conns map[string]*ClientConn
}

// NewClientPool creates a pooled HTTP/3 RoundTripper.
func NewClientPool(config ClientConfig) *ClientPool {
	return &ClientPool{
		Config: config,
		conns:  make(map[string]*ClientConn),
	}
}

// RoundTrip sends req over a pooled HTTP/3 connection for req.URL.Host,
// dialing a new connection if none is available or the existing one is closed
// or draining (GOAWAY).
func (p *ClientPool) RoundTrip(req *http.Request) (*http.Response, error) {
	if p == nil || req == nil || req.URL == nil {
		return nil, ErrHTTP3Connection
	}
	addr := req.URL.Host
	if addr == "" {
		addr = req.Host
	}
	if !strings.Contains(addr, ":") {
		addr = net.JoinHostPort(addr, "443")
	}

	p.mu.Lock()
	cc := p.conns[addr]
	if cc != nil {
		cc.mu.Lock()
		unusable := cc.closed || cc.goawaySeen
		cc.mu.Unlock()
		if unusable {
			delete(p.conns, addr)
			cc = nil
		}
	}
	p.mu.Unlock()

	if cc == nil {
		var err error
		cc, err = DialClient(req.Context(), addr, p.Config)
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		if existing := p.conns[addr]; existing != nil {
			p.mu.Unlock()
			_ = cc.Close()
			cc = existing
		} else {
			p.conns[addr] = cc
			p.mu.Unlock()
		}
	}

	resp, err := cc.RoundTrip(req)
	if err != nil {
		p.mu.Lock()
		if p.conns[addr] == cc {
			delete(p.conns, addr)
		}
		p.mu.Unlock()
	}
	return resp, err
}

// Close closes all pooled HTTP/3 connections.
func (p *ClientPool) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	conns := make([]*ClientConn, 0, len(p.conns))
	for k, cc := range p.conns {
		conns = append(conns, cc)
		delete(p.conns, k)
	}
	p.mu.Unlock()
	for _, cc := range conns {
		_ = cc.Close()
	}
	return nil
}

var _ http.RoundTripper = (*ClientPool)(nil)
