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
	"reflect"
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
	InitialToken          []byte
	EnableActiveMigration bool
	MaxPacketSize         int
	IdleTimeout           time.Duration
	MaxFieldSectionBytes  int
	MaxFrameSize          int
	QPACKMaxTableCapacity uint64
	MaxBufferedConnection int
	MaxTrackedStreams     int
}

var ErrClientConfig = errors.New("http3: invalid client configuration")

const maxReusableConnectionEvents = 64
const maxReusableDatagramResultItems = 8

// ClientConn is a single multiplexed QUIC + HTTP/3 client connection that
// implements http.RoundTripper.
type ClientConn struct {
	conn      net.PacketConn
	writeSock *ecnSocket
	remote    net.Addr
	cfg       ClientConfig
	ctx       context.Context
	cancel    context.CancelFunc

	core        *quic.ConnectionCore
	sched       *quic.PacketScheduler
	localCID    []byte
	originalCID []byte

	mu                 sync.Mutex
	processMu          sync.Mutex
	eventScratch       []quic.ConnectionEvent
	resultScratch      quic.DatagramResult
	writeMu            sync.Mutex
	connGeneration     uint64
	migrationConn      net.PacketConn
	migrationCandidate net.PacketConn
	migrationCIDSeq    uint64
	migrationOldCID    []byte
	qpackFeedbackMu    sync.Mutex
	qpackEncodeMu      sync.Mutex
	started            bool
	closed             bool
	closeErr           error
	migrationPending   bool
	migrationChallenge [8]byte
	migrationDeadline  time.Time
	migrationAttempts  int
	lastNewToken       []byte
	lastActivity       time.Time
	sentSinceReceive   bool
	switchedCID        bool
	retrySeen          bool
	goawaySeen         bool
	goawayID           uint64
	streams            map[uint64]*clientStreamState
	ctrlRecv           *quic.RecvStream
	qpackEncoder       *QPACKEncoder
	qpackEncoderSend   *quic.SendStream
	qpackDecoder       *QPACKDecoder
	qpackDecoderSend   *quic.SendStream
	criticalRecv       map[uint64]bool
	serverUniRead      map[uint64]struct{}
	ctrlState          *ControlStreamState
	settingsReady      chan struct{}
	settingsOnce       sync.Once
	wake               chan struct{}
	done               chan struct{}
	closeOnce          sync.Once
	wg                 sync.WaitGroup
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

type cancelOnCloseBody struct {
	io.ReadCloser
	onClose func()
	once    sync.Once
}

func (b *cancelOnCloseBody) Read(p []byte) (int, error) {
	if b == nil || b.ReadCloser == nil {
		return 0, io.EOF
	}
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.abort()
	}
	return n, err
}

func (b *cancelOnCloseBody) Close() error {
	if b == nil || b.ReadCloser == nil {
		return nil
	}
	err := b.ReadCloser.Close()
	b.abort()
	return err
}

func (b *cancelOnCloseBody) abort() {
	if b.onClose != nil {
		b.once.Do(b.onClose)
	}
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
	network := "udp6"
	if udpAddr.IP.To4() != nil {
		network = "udp4"
	}
	conn, err := net.ListenPacket(network, "")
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
	if config.IdleTimeout < time.Millisecond {
		return nil, ErrClientConfig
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
	tp.DisableActiveMigration = !config.EnableActiveMigration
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
		InitialToken:            config.InitialToken,
		MaxPacketSize:           config.MaxPacketSize,
	})
	if err != nil {
		_ = core.Close()
		return nil, err
	}

	connCtx, connCancel := context.WithCancel(context.Background())
	cc := &ClientConn{
		conn:          conn,
		writeSock:     newECNSocket(conn),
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
		lastActivity:  time.Now(),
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

func (cc *ClientConn) writeDatagram(conn net.PacketConn, datagram []byte) (int, uint8, error) {
	codepoint := uint8(0)
	if cc != nil && cc.core != nil && cc.core.ECNMarkingEnabled() {
		codepoint = 0x02
	}
	if cc != nil && samePacketConn(conn, cc.conn) && cc.writeSock != nil {
		return cc.writeSock.WriteToECN(datagram, cc.remote, codepoint)
	}
	return newECNSocket(conn).WriteToECN(datagram, cc.remote, codepoint)
}

func (cc *ClientConn) notifyWrite() {
	select {
	case cc.wake <- struct{}{}:
	default:
	}
}

func (cc *ClientConn) readLoop() {
	defer cc.wg.Done()
	cc.mu.Lock()
	conn := cc.conn
	generation := cc.connGeneration
	cc.mu.Unlock()
	ecnSock := newECNSocket(conn)
	buf := make([]byte, cc.cfg.MaxPacketSize+1)
	for {
		select {
		case <-cc.done:
			return
		default:
		}
		n, addr, ecn, err := ecnSock.ReadFrom(buf)
		if err != nil {
			cc.mu.Lock()
			migrated := cc.connGeneration != generation
			closed := cc.closed
			if !migrated && !closed && cc.migrationPending && samePacketConn(cc.migrationConn, conn) {
				conn = cc.conn
				generation = cc.connGeneration
				migrated = true
			}
			if migrated && !closed {
				conn = cc.conn
				generation = cc.connGeneration
			}
			cc.mu.Unlock()
			if closed {
				return
			}
			if migrated {
				ecnSock = newECNSocket(conn)
				continue
			}
			cc.fail(err)
			return
		}
		cc.mu.Lock()
		staleSocket := cc.connGeneration != generation
		if staleSocket && !cc.closed {
			conn = cc.conn
			generation = cc.connGeneration
		}
		cc.mu.Unlock()
		if staleSocket {
			ecnSock = newECNSocket(conn)
			continue
		}
		if n == 0 || n > cc.cfg.MaxPacketSize || !samePacketAddr(addr, cc.remote) {
			continue
		}
		if !cc.processDatagram(buf[:n], ecn, conn) {
			return
		}
	}
}

// readMigrationCandidate receives on the proposed local path while the normal
// reader keeps the established path available for traffic and fallback.
func (cc *ClientConn) readMigrationCandidate(conn net.PacketConn) {
	defer cc.wg.Done()
	sock := newECNSocket(conn)
	buf := make([]byte, cc.cfg.MaxPacketSize+1)
	for {
		select {
		case <-cc.done:
			return
		default:
		}
		n, addr, ecn, err := sock.ReadFrom(buf)
		if err != nil {
			cc.mu.Lock()
			pending := cc.migrationPending && samePacketConn(cc.migrationCandidate, conn)
			cc.mu.Unlock()
			if pending {
				cc.failMigration(conn)
			}
			return
		}
		if n == 0 || n > cc.cfg.MaxPacketSize || !samePacketAddr(addr, cc.remote) {
			continue
		}
		if !cc.processDatagram(buf[:n], ecn, conn) {
			return
		}
		cc.mu.Lock()
		promoted := !cc.migrationPending && cc.migrationConn == nil && samePacketConn(cc.conn, conn)
		cc.mu.Unlock()
		if promoted {
			return
		}
	}
}

func (cc *ClientConn) processDatagram(pkt []byte, ecn uint8, sourceConn net.PacketConn) bool {
	if len(pkt) == 0 {
		return false
	}
	cc.processMu.Lock()
	defer cc.processMu.Unlock()
	previousEvents := cc.eventScratch
	previousResult := cc.resultScratch
	defer func() {
		clear(cc.eventScratch)
		if cap(cc.eventScratch) <= maxReusableConnectionEvents {
			cc.eventScratch = cc.eventScratch[:0]
		} else {
			cc.eventScratch = previousEvents[:0]
		}
		cc.resultScratch = reusableDatagramResult(cc.resultScratch, previousResult)
	}()
	validatedMigration := false
	var firstHeader quic.PacketHeader
	if pkt[0]&0x80 != 0 {
		firstHeader, _ = quic.ParsePacketHeader(pkt)
	}
	result, events, perr := cc.core.ProcessDatagramWithBuffers(pkt, time.Now(), previousEvents, previousResult)
	cc.eventScratch = events
	cc.resultScratch = result
	if result.AuthenticatedPackets != 0 {
		cc.recordReceivedActivity(time.Now())
	}
	if ecn != 0 && result.AuthenticatedPackets != 0 {
		for _, pt := range result.AuthenticatedTypes {
			switch pt {
			case quic.PacketInitial:
				cc.core.RecordECN(quic.PacketNumberSpaceInitial, ecn)
			case quic.PacketHandshake:
				cc.core.RecordECN(quic.PacketNumberSpaceHandshake, ecn)
			case quic.PacketShortHeader:
				cc.core.RecordECN(quic.PacketNumberSpaceApplication, ecn)
			}
		}
	}
	if result.AuthenticatedPackets == 0 && pkt[0]&0x80 == 0 && cc.core.CheckStatelessReset(pkt) {
		cc.fail(quic.ErrStatelessReset)
		return false
	}
	if perr != nil && errors.Is(perr, quic.ErrAuthenticatedPacket) {
		cc.failQUIC(perr)
		return false
	}
	for _, unprotected := range result.Unprotected {
		switch unprotected.Type {
		case quic.PacketRetry:
			if err := cc.handleRetry(unprotected, pkt); err != nil {
				cc.fail(err)
				return false
			}
		case quic.PacketVersionNegotiation:
			if !containsVersion(unprotected.SupportedVersions, cc.cfg.Version) {
				cc.fail(quic.ErrUnsupportedVersion)
				return false
			}
		}
	}
	if closeErr := cc.core.CloseError(); closeErr != nil {
		cc.fail(closeErr)
		return false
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
		if ev.Kind == quic.ConnectionRecovery {
			cc.sched.OnRecovery(ev.Recovery)
		} else if ev.Kind == quic.ConnectionStreamData || ev.Kind == quic.ConnectionStreamReset {
			cc.dispatchStreamEvent(ev)
		} else if ev.Kind == quic.ConnectionFrameReceived && ev.Frame.Type == uint64(quic.FrameNewToken) {
			cc.mu.Lock()
			cc.lastNewToken = append([]byte(nil), ev.Frame.Data...)
			cc.mu.Unlock()
		} else if ev.Kind == quic.ConnectionFrameReceived && ev.Frame.Type == uint64(quic.FrameNewConnectionID) {
			cc.mu.Lock()
			migrationPending := cc.migrationPending
			cc.mu.Unlock()
			if migrationPending {
				continue
			}
			// Switch the packet destination CID before the queued retirement can
			// be sent. Holding writeMu prevents a concurrent writer from
			// preparing a packet with the CID we are retiring.
			cc.writeMu.Lock()
			_, cid, changed, rotateErr := cc.core.RotatePeerConnectionID()
			if rotateErr == nil && changed {
				cc.sched.SetDestinationConnectionID(cid)
			}
			cc.writeMu.Unlock()
			if rotateErr != nil {
				cc.fail(rotateErr)
				return false
			}
			if changed {
				cc.notifyWrite()
			}
		} else if ev.Kind == quic.ConnectionFrameReceived && ev.Frame.Type == uint64(quic.FramePathChallenge) {
			if len(ev.Frame.Data) == 8 {
				var challenge [8]byte
				copy(challenge[:], ev.Frame.Data)
				wire, frameErr := quic.AppendPathFrame(nil, quic.FramePathResponse, challenge)
				if frameErr != nil || cc.sendPathFrameOn(sourceConn, wire) != nil {
					if frameErr != nil {
						cc.fail(frameErr)
					} else {
						cc.fail(ErrHTTP3Connection)
					}
					return false
				}
			}
		} else if ev.Kind == quic.ConnectionFrameReceived && ev.Frame.Type == uint64(quic.FramePathResponse) {
			cc.mu.Lock()
			if cc.migrationPending && samePacketConn(sourceConn, cc.migrationCandidate) && len(ev.Frame.Data) == len(cc.migrationChallenge) &&
				bytes.Equal(ev.Frame.Data, cc.migrationChallenge[:]) {
				cc.migrationPending = false
				cc.migrationDeadline = time.Time{}
				cc.migrationAttempts = 0
				cc.migrationChallenge = [8]byte{}
				validatedMigration = true
			}
			cc.mu.Unlock()
		}
	}
	if validatedMigration {
		cc.commitMigration(sourceConn)
	}
	cc.notifyWrite()
	return true
}

func (cc *ClientConn) handleRetry(header quic.PacketHeader, packet []byte) error {
	if header.Version != cc.cfg.Version || !bytes.Equal(header.DestinationConnectionID, cc.localCID) ||
		bytes.Equal(header.SourceConnectionID, cc.originalCID) ||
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
		idleTimeout := cc.effectiveIdleTimeout()
		cc.mu.Lock()
		idleDeadline := cc.lastActivity.Add(idleTimeout)
		cc.mu.Unlock()
		if !hasDeadline || idleDeadline.Before(deadline) {
			deadline, hasDeadline = idleDeadline, true
		}
		cc.mu.Lock()
		if cc.migrationPending && (!hasDeadline || cc.migrationDeadline.Before(deadline)) {
			deadline, hasDeadline = cc.migrationDeadline, true
		}
		cc.mu.Unlock()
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
			if !time.Now().Before(cc.idleDeadline()) {
				cc.fail(ErrHTTP3Connection)
				return
			}
			if err := cc.retryMigrationValidation(time.Now()); err != nil {
				cc.fail(err)
				return
			}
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

func (cc *ClientConn) effectiveIdleTimeout() time.Duration {
	idleTimeout := cc.cfg.IdleTimeout
	if parameters, ok := cc.core.PeerTransportParameters(); ok && parameters.MaxIdleTimeout != 0 {
		maxMillis := uint64((time.Duration(1<<63 - 1)) / time.Millisecond)
		peerTimeout := time.Duration(1<<63 - 1)
		if parameters.MaxIdleTimeout <= maxMillis {
			peerTimeout = time.Duration(parameters.MaxIdleTimeout) * time.Millisecond
		}
		if peerTimeout < idleTimeout {
			idleTimeout = peerTimeout
		}
	}
	if minimum := cc.core.MinimumIdleTimeout(); idleTimeout < minimum {
		return minimum
	}
	return idleTimeout
}

func (cc *ClientConn) idleDeadline() time.Time {
	idleTimeout := cc.effectiveIdleTimeout()
	cc.mu.Lock()
	lastActivity := cc.lastActivity
	cc.mu.Unlock()
	return lastActivity.Add(idleTimeout)
}

func (cc *ClientConn) recordReceivedActivity(now time.Time) {
	cc.mu.Lock()
	cc.lastActivity = now
	cc.sentSinceReceive = false
	cc.mu.Unlock()
}

func (cc *ClientConn) recordSentActivity(now time.Time) {
	cc.mu.Lock()
	if !cc.sentSinceReceive {
		cc.lastActivity = now
		cc.sentSinceReceive = true
	}
	cc.mu.Unlock()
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
			if cc.core.Ready() {
				probe, pok, perr := cc.sched.PrepareMTUProbe(time.Now())
				if perr != nil {
					cc.fail(perr)
					return
				}
				if pok {
					pn, ecn, pwerr := cc.writeDatagram(cc.conn, probe.Datagram)
					if pwerr != nil || pn != len(probe.Datagram) {
						_ = cc.sched.AbandonWithECN(probe, ecn)
						if pwerr == nil {
							pwerr = io.ErrShortWrite
						}
						cc.fail(pwerr)
						return
					}
					if commitErr := cc.sched.CommitWithECN(probe, time.Now(), ecn); commitErr != nil {
						cc.fail(commitErr)
						return
					}
					if probe.AckEliciting() {
						cc.recordSentActivity(time.Now())
					}
				}
			}
			return
		}
		if prep.AckEliciting() && cc.core.PacingDelay(time.Now()) > 0 {
			_ = cc.sched.AbandonUnsent(prep)
			return
		}
		n, ecn, werr := cc.writeDatagram(cc.conn, prep.Datagram)
		if werr != nil || n != len(prep.Datagram) {
			_ = cc.sched.AbandonWithECN(prep, ecn)
			if werr == nil {
				werr = io.ErrShortWrite
			}
			cc.fail(werr)
			return
		}
		if err := cc.sched.CommitWithECN(prep, time.Now(), ecn); err != nil {
			cc.fail(err)
			return
		}
		if prep.AckEliciting() {
			cc.recordSentActivity(time.Now())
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
	n, ecn, err := cc.writeDatagram(cc.conn, prep.Datagram)
	if err != nil || n != len(prep.Datagram) {
		_ = cc.sched.AbandonWithECN(prep, ecn)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	if err := cc.sched.CommitWithECN(prep, time.Now(), ecn); err != nil {
		return err
	}
	if prep.AckEliciting() {
		cc.recordSentActivity(time.Now())
	}
	return nil
}

func (cc *ClientConn) sendPathFrame(frame []byte) error {
	return cc.sendPathFrameOn(nil, frame)
}

func (cc *ClientConn) sendPathFrameOn(conn net.PacketConn, frame []byte) error {
	cc.writeMu.Lock()
	defer cc.writeMu.Unlock()
	if conn == nil {
		conn = cc.conn
	}
	prepared, ok, err := cc.sched.PreparePathPacket(frame, time.Now())
	if err != nil || !ok {
		return err
	}
	n, ecn, err := cc.writeDatagram(conn, prepared.Datagram)
	if err != nil || n != len(prepared.Datagram) {
		_ = cc.sched.AbandonWithECN(prepared, ecn)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	if err := cc.sched.CommitWithECN(prepared, time.Now(), ecn); err != nil {
		return err
	}
	if prepared.AckEliciting() {
		cc.recordSentActivity(time.Now())
	}
	return nil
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
	if req == nil {
		return nil, ErrHTTP3Connection
	}
	var bodyCloseOnce sync.Once
	closeRequestBody := func() {
		if req.Body != nil {
			bodyCloseOnce.Do(func() { _ = req.Body.Close() })
		}
	}
	closeBodyOnReturn := true
	defer func() {
		if closeBodyOnReturn {
			closeRequestBody()
		}
	}()
	if cc == nil {
		return nil, ErrHTTP3Connection
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	var connectProtocol string
	hasConnectProtocol := false
	for name, values := range req.Header {
		if !strings.EqualFold(name, ":protocol") {
			continue
		}
		if hasConnectProtocol || len(values) != 1 {
			return nil, ErrMalformedRequest
		}
		hasConnectProtocol = true
		connectProtocol = values[0]
	}
	if hasConnectProtocol && method != http.MethodConnect {
		return nil, ErrMalformedRequest
	}
	// Build and validate the complete request head before allocating a QUIC
	// stream. A malformed request must not consume a stream ID or enter the
	// connection's stream state.
	scheme := "https"
	if req.URL != nil && req.URL.Scheme != "" {
		scheme = strings.ToLower(req.URL.Scheme)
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
	fields := make([]Field, 0, 5+len(req.Header))
	fields = append(fields, Field{Name: ":method", Value: method})
	if method == http.MethodConnect && !hasConnectProtocol {
		fields = append(fields, Field{Name: ":authority", Value: host})
	} else {
		fields = append(fields,
			Field{Name: ":scheme", Value: scheme},
			Field{Name: ":authority", Value: host},
			Field{Name: ":path", Value: path},
		)
		if hasConnectProtocol {
			fields = append(fields, Field{Name: ":protocol", Value: connectProtocol})
		}
	}
	for name, values := range req.Header {
		lower := strings.ToLower(name)
		if lower == ":protocol" {
			continue
		}
		switch lower {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade":
			continue
		}
		for _, val := range values {
			if lower == "te" && !strings.EqualFold(strings.TrimSpace(val), "trailers") {
				return nil, ErrMalformedRequest
			}
			fields = append(fields, Field{Name: lower, Value: val})
		}
	}
	if req.ContentLength < -1 {
		return nil, ErrRequestContentLength
	}
	hasHeaderContentLength := false
	for _, field := range fields {
		if field.Name == "content-length" {
			hasHeaderContentLength = true
			break
		}
	}
	emptyBodyMethod := method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch
	knownEmptyBody := req.Body == nil || req.Body == http.NoBody
	if !hasHeaderContentLength && (req.ContentLength > 0 || req.ContentLength == 0 && knownEmptyBody && emptyBodyMethod) {
		fields = append(fields, Field{Name: "content-length", Value: strconv.FormatInt(req.ContentLength, 10)})
	}
	requestHead, err := DecodeRequestHead(fields, true)
	if err != nil {
		return nil, err
	}
	if req.ContentLength > 0 && requestHead.ContentLength != req.ContentLength {
		return nil, ErrRequestContentLength
	}
	enforceContentLength := requestHead.HasContentLength
	expectedContentLength := requestHead.ContentLength
	if knownEmptyBody && enforceContentLength && expectedContentLength != 0 {
		return nil, ErrRequestContentLength
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	maxFieldBytes := cc.cfg.MaxFieldSectionBytes
	cc.mu.Lock()
	if cc.closed || cc.goawaySeen || cc.core == nil || cc.ctrlState == nil ||
		cc.qpackEncoder == nil || cc.qpackEncoderSend == nil {
		cc.mu.Unlock()
		return nil, ErrHTTP3Connection
	}
	if hasConnectProtocol && !cc.ctrlState.Settings.EnableConnectProtocol {
		cc.mu.Unlock()
		return nil, ErrExtendedConnectNotEnabled
	}
	peerFieldLimit := cc.ctrlState.Settings.MaxFieldSectionSize
	if peerFieldLimit != 0 && peerFieldLimit < uint64(maxFieldBytes) {
		maxFieldBytes = int(peerFieldLimit)
	}
	cc.mu.Unlock()
	if err := validateFieldSectionFields(fields, maxFieldBytes); err != nil {
		return nil, err
	}
	cc.mu.Lock()
	if cc.closed || cc.goawaySeen || cc.core == nil || cc.ctrlState == nil ||
		cc.qpackEncoder == nil || cc.qpackEncoderSend == nil {
		cc.mu.Unlock()
		return nil, ErrHTTP3Connection
	}
	if hasConnectProtocol && !cc.ctrlState.Settings.EnableConnectProtocol {
		cc.mu.Unlock()
		return nil, ErrExtendedConnectNotEnabled
	}
	streamID, recv, send, err := cc.core.OpenBidirectionalStream(0)
	if err != nil {
		cc.mu.Unlock()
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
	cc.streams[streamID] = st
	cc.mu.Unlock()
	uploadCtx, uploadCancel := context.WithCancel(req.Context())
	cancelUploadOnReturn := true
	defer func() {
		if cancelUploadOnReturn {
			uploadCancel()
		}
	}()

	abortRequest := func(err error) (*http.Response, error) {
		uploadCancel()
		_ = send.Abort(ErrorRequestCancelled)
		_ = cc.core.StopReceivingStream(streamID, ErrorRequestCancelled)
		cc.notifyWrite()
		return nil, err
	}
	go cc.readResponseStream(st)

	cc.qpackEncodeMu.Lock()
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
	reportUploadError := func(err error) {
		if method == http.MethodConnect {
			uploadCancel()
			closeRequestBody()
			_ = send.Abort(ErrorRequestCancelled)
			_ = cc.core.StopReceivingStream(streamID, ErrorRequestCancelled)
			cc.notifyWrite()
		}
		uploadDone <- err
	}
	go func() {
		var uploaded int64
		if req.Body != nil {
			buf := make([]byte, 16<<10)
			frameBuf := make([]byte, 0, len(buf)+16)
			emptyReads := 0
			for {
				if err := uploadCtx.Err(); err != nil {
					reportUploadError(err)
					return
				}
				n, readErr := req.Body.Read(buf)
				if n > 0 {
					emptyReads = 0
					if enforceContentLength && int64(n) > expectedContentLength-uploaded {
						reportUploadError(ErrRequestContentLength)
						return
					}
					frame, frameErr := AppendFrame(frameBuf[:0], FrameData, buf[:n])
					if frameErr != nil {
						reportUploadError(frameErr)
						return
					}
					frameBuf = frame
					if _, writeErr := send.WriteContext(uploadCtx, frameBuf); writeErr != nil {
						reportUploadError(writeErr)
						return
					}
					uploaded += int64(n)
					cc.notifyWrite()
				}
				if readErr == io.EOF {
					if enforceContentLength && uploaded != expectedContentLength {
						reportUploadError(ErrRequestContentLength)
						return
					}
					break
				}
				if readErr != nil {
					reportUploadError(readErr)
					return
				}
				if n == 0 {
					emptyReads++
					if emptyReads >= 100 {
						reportUploadError(io.ErrNoProgress)
						return
					}
				}
			}
		}
		if method != http.MethodConnect {
			if err := cc.writeRequestTrailers(uploadCtx, streamID, send, req.Trailer); err != nil {
				reportUploadError(err)
				return
			}
		}
		if err := send.CloseWrite(); err != nil {
			reportUploadError(err)
			return
		}
		cc.notifyWrite()
		uploadDone <- nil
	}()

	var uploadErrCh <-chan error = uploadDone
	for {
		select {
		case resp := <-st.respCh:
			if method == http.MethodConnect && resp.StatusCode >= 200 && resp.StatusCode < 300 && uploadErrCh != nil {
				// A successful CONNECT turns the bidirectional request stream into
				// a tunnel. Keep the upload alive after RoundTrip returns; closing
				// the response body or cancelling the request tears down both halves.
				closeBodyOnReturn = false
				cancelUploadOnReturn = false
				var tunnelCloseOnce sync.Once
				cancelTunnel := func() {
					tunnelCloseOnce.Do(func() {
						uploadCancel()
						closeRequestBody()
						_ = send.Abort(ErrorRequestCancelled)
						cc.notifyWrite()
					})
				}
				stopRequestContext := context.AfterFunc(req.Context(), cancelTunnel)
				stopConnectionContext := context.AfterFunc(cc.ctx, cancelTunnel)
				resp.Body = &cancelOnCloseBody{ReadCloser: resp.Body, onClose: func() {
					stopRequestContext()
					stopConnectionContext()
					cancelTunnel()
				}}
				return resp, nil
			}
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

func (cc *ClientConn) writeRequestTrailers(ctx context.Context, streamID uint64, send *quic.SendStream, trailer http.Header) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var fields []Field
	for rawName, values := range trailer {
		name := strings.ToLower(rawName)
		for _, value := range values {
			fields = append(fields, Field{Name: name, Value: value})
		}
	}
	if len(fields) == 0 {
		return nil
	}
	if err := validateTrailers(fields); err != nil {
		return err
	}
	cc.qpackEncodeMu.Lock()
	defer cc.qpackEncodeMu.Unlock()
	maxFieldBytes := cc.cfg.MaxFieldSectionBytes
	peerFieldLimit := cc.ctrlState.Settings.MaxFieldSectionSize
	if peerFieldLimit != 0 && peerFieldLimit < uint64(maxFieldBytes) {
		maxFieldBytes = int(peerFieldLimit)
	}
	instructions, section, err := cc.qpackEncoder.Encode(streamID, fields, maxFieldBytes)
	if err != nil {
		return err
	}
	if len(instructions) != 0 {
		if err := writeQUICStream(cc.ctx, cc.qpackEncoderSend, instructions); err != nil {
			cc.fail(err)
			return err
		}
		cc.notifyWrite()
	}
	frame, err := AppendFrame(nil, FrameHeaders, section)
	if err != nil {
		cc.qpackEncoder.DiscardPendingSection(streamID)
		return err
	}
	n, err := send.WriteContext(ctx, frame)
	if err != nil {
		if n == 0 {
			cc.qpackEncoder.DiscardPendingSection(streamID)
		}
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	cc.notifyWrite()
	return nil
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
	stopContext := context.AfterFunc(st.req.Context(), func() {
		_ = cc.core.StopReceivingStream(st.id, ErrorRequestCancelled)
		cc.notifyWrite()
		_ = pw.CloseWithError(st.req.Context().Err())
	})
	defer stopContext()
	sentResp := false
	var contentLength int64
	var hasContentLength bool
	var bodyBytes int64
	var haveTrailers bool
	var bodyForbidden bool
	var connectTunnel bool

	for {
		n, rerr := st.recv.Read(buf)
		if n > 0 {
			_, _ = cc.core.QueueReceiveFlowControlUpdates()
			cc.notifyWrite()
			if ferr := dec.Feed(buf[:n], func(f Frame) error {
				switch f.Type {
				case FramePushPromise:
					if connectTunnel {
						return ErrUnexpectedFrame
					}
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
					if haveTrailers || connectTunnel {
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
								return ErrMalformedResponse
							}
							if fld.Name == ":status" {
								if statusCode != 0 || regularSeen || len(fld.Value) != 3 {
									return ErrMalformedResponse
								}
								for i := range fld.Value {
									if fld.Value[i] < '0' || fld.Value[i] > '9' {
										return ErrMalformedResponse
									}
								}
								code, cerr := strconv.Atoi(fld.Value)
								if cerr != nil {
									return ErrMalformedResponse
								}
								statusCode = code
								continue
							}
							if strings.HasPrefix(fld.Name, ":") {
								return ErrMalformedResponse
							}
							regularSeen = true
							switch fld.Name {
							case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade", "te":
								return ErrMalformedResponse
							}
							if fld.Name == "content-length" {
								if st.req.Method == http.MethodConnect && statusCode >= 200 && statusCode < 300 {
									// CONNECT switches the stream to tunnel framing. RFC 9110
									// requires clients to ignore Content-Length on a successful
									// CONNECT response, including its value and framing effects.
									continue
								}
								length, lerr := parseContentLength(fld.Value)
								if lerr != nil || hasResponseLength && responseLength != length {
									return ErrMalformedResponse
								}
								responseLength, hasResponseLength = length, true
							}
							hdr.Add(http.CanonicalHeaderKey(fld.Name), fld.Value)
						}
						if statusCode < 100 || statusCode > 599 || statusCode == 101 {
							return ErrMalformedResponse
						}
						if hasResponseLength && (statusCode < 200 || statusCode == http.StatusNoContent ||
							statusCode == http.StatusResetContent && responseLength != 0) {
							return ErrMalformedResponse
						}
						connectTunnel = st.req.Method == http.MethodConnect && statusCode >= 200 && statusCode < 300
						bodyForbiddenResponse := !connectTunnel && (st.req.Method == http.MethodHead || statusCode == http.StatusNoContent ||
							statusCode == http.StatusResetContent || statusCode == http.StatusNotModified)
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
					if st.resp == nil || bodyForbidden || haveTrailers {
						return ErrUnexpectedFrame
					}
					payloadBytes := int64(len(f.Payload))
					if payloadBytes > int64(^uint64(0)>>1)-bodyBytes ||
						hasContentLength && payloadBytes > contentLength-bodyBytes {
						return ErrMalformedResponse
					}
					bodyBytes += payloadBytes
					// Pipe.Write consumes the payload before returning. FrameDecoder
					// keeps its backing buffer stable until this callback returns, so
					// writing the alias directly avoids a per-frame allocation/copy.
					if _, werr := pw.Write(f.Payload); werr != nil {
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
				if errors.Is(ferr, ErrUnexpectedFrame) || errors.Is(ferr, ErrHTTP3ID) ||
					errors.Is(ferr, ErrMalformedFrame) || errors.Is(ferr, ErrFrameLimit) {
					if !sentResp {
						st.errCh <- ferr
					}
					cc.failHTTP3(ferr)
					return
				}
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
				cc.failHTTP3(err)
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
		if cc.done != nil {
			close(cc.done)
		}
		if cc.core != nil {
			_ = cc.core.Close()
		}
		cc.mu.Lock()
		active, old, candidate := cc.conn, cc.migrationConn, cc.migrationCandidate
		cc.mu.Unlock()
		if active != nil {
			_ = active.Close()
		}
		if old != nil && !samePacketConn(old, active) {
			_ = old.Close()
		}
		if candidate != nil && !samePacketConn(candidate, active) && !samePacketConn(candidate, old) {
			_ = candidate.Close()
		}
	})
}

// LastNewToken returns the most recent NEW_TOKEN address-validation token
// received from the server, if any.
func (cc *ClientConn) LastNewToken() []byte {
	if cc == nil {
		return nil
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return append([]byte(nil), cc.lastNewToken...)
}

func (cc *ClientConn) retryMigrationValidation(now time.Time) error {
	cc.mu.Lock()
	if !cc.migrationPending || now.Before(cc.migrationDeadline) {
		cc.mu.Unlock()
		return nil
	}
	if cc.migrationAttempts >= 3 {
		candidate := cc.migrationCandidate
		cc.mu.Unlock()
		cc.failMigration(candidate)
		return nil
	}
	challenge := cc.migrationChallenge
	cc.migrationAttempts++
	cc.migrationDeadline = now.Add(cc.core.ProbeTimeout())
	cc.mu.Unlock()
	wire, err := quic.AppendPathFrame(nil, quic.FramePathChallenge, challenge)
	if err != nil {
		return err
	}
	return cc.sendPathFrame(wire)
}

func (cc *ClientConn) commitMigration(candidate net.PacketConn) {
	cc.writeMu.Lock()
	cc.mu.Lock()
	if cc.closed || !samePacketConn(cc.migrationCandidate, candidate) || cc.migrationPending {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return
	}
	old := cc.migrationConn
	sequence := cc.migrationCIDSeq
	if err := cc.core.ActivatePeerConnectionID(sequence); err != nil {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		cc.failMigration(candidate)
		return
	}
	cc.conn = candidate
	cc.connGeneration++
	cc.migrationConn = nil
	cc.migrationCandidate = nil
	cc.migrationOldCID = nil
	cc.migrationDeadline = time.Time{}
	cc.migrationAttempts = 0
	cc.migrationChallenge = [8]byte{}
	cc.mu.Unlock()
	if old != nil && !samePacketConn(old, candidate) {
		_ = old.Close()
	}
	cc.writeMu.Unlock()
	cc.notifyWrite()
}

func (cc *ClientConn) failMigration(candidate net.PacketConn) {
	if cc == nil || candidate == nil {
		return
	}
	cc.writeMu.Lock()
	cc.mu.Lock()
	if cc.closed || !cc.migrationPending || !samePacketConn(cc.migrationCandidate, candidate) {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return
	}
	old := cc.migrationConn
	oldCID := append([]byte(nil), cc.migrationOldCID...)
	cc.conn = old
	cc.writeSock = newECNSocket(old)
	cc.connGeneration++
	cc.migrationConn = nil
	cc.migrationCandidate = nil
	cc.migrationCIDSeq = 0
	cc.migrationOldCID = nil
	cc.migrationPending = false
	cc.migrationDeadline = time.Time{}
	cc.migrationAttempts = 0
	cc.migrationChallenge = [8]byte{}
	cc.sched.SetDestinationConnectionID(oldCID)
	cc.mu.Unlock()
	_ = cc.core.ResetRecoveryForPath()
	cc.sched.ResetPLPMTUD()
	if !samePacketConn(candidate, old) {
		_ = candidate.Close()
	}
	cc.writeMu.Unlock()
	cc.notifyWrite()
}

// Migrate probes a new outbound PacketConn (e.g. after a local socket rebind).
// The old path and CID remain available until PATH_RESPONSE validates the new
// path; failure restores the old path.
func (cc *ClientConn) Migrate(newConn net.PacketConn) error {
	if cc == nil || newConn == nil || !cc.cfg.EnableActiveMigration {
		return ErrHTTP3Connection
	}
	if cc.core == nil || cc.sched == nil {
		return ErrHTTP3Connection
	}
	if !cc.core.Ready() {
		return ErrHTTP3Connection
	}
	peerParameters, ok := cc.core.PeerTransportParameters()
	if !ok || peerParameters.DisableActiveMigration {
		return ErrHTTP3Connection
	}
	var challenge [8]byte
	if _, err := rand.Read(challenge[:]); err != nil {
		return err
	}
	wire, err := quic.AppendPathFrame(nil, quic.FramePathChallenge, challenge)
	if err != nil {
		return err
	}
	cc.writeMu.Lock()
	cc.mu.Lock()
	if cc.closed || cc.conn == nil || cc.core == nil || cc.sched == nil {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return ErrHTTP3Connection
	}
	oldConn := cc.conn
	if cc.migrationPending {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return ErrHTTP3Connection
	}
	if samePacketConn(oldConn, newConn) {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return nil
	}
	sequence, cid, available, rotateErr := cc.core.AvailablePeerConnectionID()
	if rotateErr != nil {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return rotateErr
	} else if !available {
		cc.mu.Unlock()
		cc.writeMu.Unlock()
		return ErrHTTP3Connection
	}
	cc.conn = newConn // Writes use the candidate path while both readers remain active.
	cc.writeSock = newECNSocket(newConn)
	cc.migrationConn = oldConn
	cc.migrationCandidate = newConn
	cc.migrationCIDSeq = sequence
	cc.migrationOldCID = cc.sched.DestinationConnectionID()
	cc.sched.SetDestinationConnectionID(cid)
	cc.migrationPending = true
	cc.migrationChallenge = challenge
	cc.migrationAttempts = 1
	cc.migrationDeadline = time.Now().Add(cc.core.ProbeTimeout())
	cc.wg.Add(1)
	go cc.readMigrationCandidate(newConn)
	cc.mu.Unlock()
	if err := cc.core.ResetRecoveryForPath(); err != nil {
		cc.writeMu.Unlock()
		cc.failMigration(newConn)
		return err
	}
	cc.sched.ResetPLPMTUD()
	cc.writeMu.Unlock()
	if err := cc.sendPathFrame(wire); err != nil {
		cc.failMigration(newConn)
		return err
	}
	cc.notifyWrite()
	return nil
}

func samePacketConn(a, b net.PacketConn) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	t := reflect.TypeOf(a)
	if t != reflect.TypeOf(b) || !t.Comparable() {
		return false
	}
	return a == b
}

func samePacketAddr(a, b net.Addr) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	udpA, okA := a.(*net.UDPAddr)
	udpB, okB := b.(*net.UDPAddr)
	if okA && okB {
		return udpA.Port == udpB.Port && udpA.Zone == udpB.Zone && udpA.IP.Equal(udpB.IP)
	}
	return a.String() == b.String()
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

	mu         sync.Mutex
	conns      map[string]*ClientConn
	tokens     map[string][]byte
	dialing    map[string]*clientPoolDial
	closed     bool
	dialCtx    context.Context
	dialCancel context.CancelFunc
	dialWG     sync.WaitGroup
}

type clientPoolDial struct {
	done chan struct{}
	conn *ClientConn
	err  error
}

// NewClientPool creates a pooled HTTP/3 RoundTripper.
func NewClientPool(config ClientConfig) *ClientPool {
	dialCtx, dialCancel := context.WithCancel(context.Background())
	return &ClientPool{
		Config:     config,
		conns:      make(map[string]*ClientConn),
		tokens:     make(map[string][]byte),
		dialing:    make(map[string]*clientPoolDial),
		dialCtx:    dialCtx,
		dialCancel: dialCancel,
	}
}

func clientPoolAddress(req *http.Request) (string, error) {
	if req == nil || req.URL == nil {
		return "", ErrHTTP3Connection
	}
	host, port := req.URL.Hostname(), req.URL.Port()
	if host == "" {
		authority := req.Host
		if parsedHost, parsedPort, err := net.SplitHostPort(authority); err == nil {
			host, port = parsedHost, parsedPort
		} else {
			host = strings.TrimPrefix(strings.TrimSuffix(authority, "]"), "[")
		}
	}
	if host == "" {
		return "", ErrHTTP3Connection
	}
	if port == "" {
		port = "443"
		if strings.EqualFold(req.URL.Scheme, "http") {
			port = "80"
		}
	}
	return net.JoinHostPort(host, port), nil
}

// RoundTrip sends req over a pooled HTTP/3 connection for req.URL.Host,
// dialing a new connection if none is available or the existing one is closed
// or draining (GOAWAY).
func (p *ClientPool) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, ErrHTTP3Connection
	}
	handedOff := false
	defer func() {
		if !handedOff && req.Body != nil {
			_ = req.Body.Close()
		}
	}()
	if p == nil || req.URL == nil {
		return nil, ErrHTTP3Connection
	}
	addr, err := clientPoolAddress(req)
	if err != nil {
		return nil, err
	}

	var cc *ClientConn
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, net.ErrClosed
		}
		if p.dialCtx == nil {
			p.dialCtx, p.dialCancel = context.WithCancel(context.Background())
		}
		if p.conns == nil {
			p.conns = make(map[string]*ClientConn)
		}
		if p.tokens == nil {
			p.tokens = make(map[string][]byte)
		}
		if p.dialing == nil {
			p.dialing = make(map[string]*clientPoolDial)
		}
		cc = p.conns[addr]
		if cc != nil {
			cc.mu.Lock()
			usable := !cc.closed && !cc.goawaySeen
			cc.mu.Unlock()
			if !usable {
				delete(p.conns, addr)
				cc = nil
			}
		}
		if cc != nil {
			p.mu.Unlock()
			break
		}
		if call := p.dialing[addr]; call != nil {
			p.mu.Unlock()
			select {
			case <-call.done:
				if errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded) {
					// The request that started this dial was canceled. Let a live
					// waiter retry with its own context.
					continue
				}
				if call.err != nil {
					return nil, call.err
				}
				cc = call.conn
				if cc != nil {
					break
				}
				continue
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			if cc != nil {
				break
			}
			continue
		}

		call := &clientPoolDial{done: make(chan struct{})}
		p.dialing[addr] = call
		poolDialCtx := p.dialCtx
		p.dialWG.Add(1)
		cfg := p.Config
		if tok := p.tokens[addr]; len(tok) > 0 && len(cfg.InitialToken) == 0 {
			cfg.InitialToken = append([]byte(nil), tok...)
		}
		p.mu.Unlock()

		dialCtx, dialCancel := context.WithCancel(req.Context())
		stopPoolCancel := context.AfterFunc(poolDialCtx, dialCancel)
		conn, dialErr := DialClient(dialCtx, addr, cfg)
		stopPoolCancel()
		dialCancel()
		p.mu.Lock()
		poolClosed := p.closed
		if poolClosed {
			dialErr = net.ErrClosed
		}
		if dialErr == nil {
			p.conns[addr] = conn
		}
		call.conn, call.err = conn, dialErr
		delete(p.dialing, addr)
		close(call.done)
		p.mu.Unlock()
		if poolClosed && conn != nil {
			_ = conn.Close()
		}
		p.dialWG.Done()
		if dialErr != nil {
			return nil, dialErr
		}
		cc = conn
		break
	}

	handedOff = true
	resp, err := cc.RoundTrip(req)
	if tok := cc.LastNewToken(); len(tok) > 0 {
		p.mu.Lock()
		p.tokens[addr] = tok
		p.mu.Unlock()
	}
	if err != nil {
		cc.mu.Lock()
		usable := !cc.closed && !cc.goawaySeen
		cc.mu.Unlock()
		if !usable {
			p.mu.Lock()
			if p.conns[addr] == cc {
				delete(p.conns, addr)
			}
			p.mu.Unlock()
		}
	}
	return resp, err
}

// Close permanently closes the pool, its pooled connections, and in-flight dials.
func (p *ClientPool) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	p.closed = true
	if p.dialCancel != nil {
		p.dialCancel()
	}
	conns := make([]*ClientConn, 0, len(p.conns))
	for k, cc := range p.conns {
		conns = append(conns, cc)
		delete(p.conns, k)
	}
	p.mu.Unlock()
	for _, cc := range conns {
		_ = cc.Close()
	}
	p.dialWG.Wait()
	return nil
}

var _ http.RoundTripper = (*ClientPool)(nil)
