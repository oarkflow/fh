package http3

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oarkflow/fh/internal/quic"
)

const serverCIDLength = 8
const maxTrackedHandshakeIPs = 1 << 16

var (
	ErrServerClosed         = errors.New("http3: server closed")
	ErrServerConfig         = errors.New("http3: invalid server configuration")
	errAmplificationBlocked = errors.New("http3: amplification limit reached")
)

// ServerConfig configures fh's HTTP/3 UDP server. TLSConfig must contain the
// server certificate and any client-certificate policy the application wants.
type ServerConfig struct {
	TLSConfig                   *tls.Config
	Handler                     http.Handler
	Version                     uint32
	MaxPacketSize               int
	IdleTimeout                 time.Duration
	MaxConnections              int
	MaxQueuedDatagrams          int
	MaxGlobalQueuedDatagrams    int
	MaxServerBufferedBytes      int64
	MaxHandshakesPerIPPerSecond int
	RequireRetry                bool // Validate client addresses statelessly before allocating connection state.
	EnableActiveMigration       bool // Allow PATH_CHALLENGE-validated connection migration.
	EnableConnectProtocol       bool // Advertise SETTINGS_ENABLE_CONNECT_PROTOCOL for extended CONNECT tunnels.
	MaxConcurrentRequests       int
	MaxBufferedConnection       int
	MaxTrackedStreams           int
}

type ipRateEntry struct {
	windowSec int64
	count     int
}

// Server serves HTTP/3 on a PacketConn. It owns connection admission and UDP
// demultiplexing; each connection has a serialized QUIC event loop.
type Server struct {
	conn         net.PacketConn
	writeSock    *ecnSocket
	cfg          ServerConfig
	datagramPool sync.Pool

	mu              sync.Mutex
	byCID           map[string]*serverConnection
	active          map[*serverConnection]struct{}
	ipRates         map[string]ipRateEntry
	ipRatesPrunedAt int64
	closing         bool
	serving         bool
	wg              sync.WaitGroup
	close           sync.Once
	closeErr        error
	retryKey        [32]byte
	resetKey        [32]byte
	queuedDatagrams atomic.Int64
	queuedBytes     atomic.Int64
	totalConns      atomic.Uint64
	handshakesOK    atomic.Uint64
	retriesSent     atomic.Uint64
	resetsSent      atomic.Uint64
	rateLimited     atomic.Uint64
}

// ServerStats exposes live operational metrics for an HTTP/3 server.
type ServerStats struct {
	ActiveConnections uint64
	TotalConnections  uint64
	HandshakesOK      uint64
	RetriesSent       uint64
	StatelessResets   uint64
	RateLimited       uint64
	QueuedDatagrams   int64
	QueuedBytes       int64
}

// Stats returns a point-in-time snapshot of HTTP/3 server metrics.
func (s *Server) Stats() ServerStats {
	if s == nil {
		return ServerStats{}
	}
	s.mu.Lock()
	active := uint64(len(s.active))
	s.mu.Unlock()
	return ServerStats{
		ActiveConnections: active,
		TotalConnections:  s.totalConns.Load(),
		HandshakesOK:      s.handshakesOK.Load(),
		RetriesSent:       s.retriesSent.Load(),
		StatelessResets:   s.resetsSent.Load(),
		RateLimited:       s.rateLimited.Load(),
		QueuedDatagrams:   s.queuedDatagrams.Load(),
		QueuedBytes:       s.queuedBytes.Load(),
	}
}

type serverDatagram struct {
	data []byte
	addr net.Addr
	ecn  uint8
}

type serverConnection struct {
	server        *Server
	core          *quic.ConnectionCore
	sched         *quic.PacketScheduler
	h3            *ServerConn
	eventScratch  []quic.ConnectionEvent
	resultScratch quic.DatagramResult

	serverCID               []byte
	localCIDs               map[uint64][]byte
	highestLocalCIDSequence uint64
	original                []byte
	peerCID                 []byte
	remote                  net.Addr
	incoming                chan serverDatagram
	wake                    chan struct{}
	protocolErr             chan error
	done                    chan struct{}

	pendingMigrationAddr      net.Addr
	pendingMigrationChallenge [8]byte
	hasPendingMigration       bool
	pendingMigrationReceived  int64
	pendingMigrationSent      int64
	pendingMigrationDeadline  time.Time
	pendingMigrationAttempts  int

	validated        bool
	received         int64
	sent             int64
	lastActivity     time.Time
	sentSinceReceive bool
	startedHTTP      bool
	stopOnce         sync.Once
}

func (c *serverConnection) writeDatagram(datagram []byte, addr net.Addr) (int, uint8, error) {
	if c == nil || c.server == nil || c.server.writeSock == nil {
		return 0, 0, ErrServerConfig
	}
	codepoint := uint8(0)
	if c.core != nil && c.core.ECNMarkingEnabled() {
		codepoint = 0x02
	}
	return c.server.writeSock.WriteToECN(datagram, addr, codepoint)
}

// NewServer creates an HTTP/3 server around a UDP-capable PacketConn.
func NewServer(conn net.PacketConn, config ServerConfig) (*Server, error) {
	if conn == nil || config.TLSConfig == nil {
		return nil, ErrServerConfig
	}
	if config.Version == 0 {
		config.Version = quic.Version1
	}
	if config.Version != quic.Version1 && config.Version != quic.Version2 {
		return nil, quic.ErrUnsupportedVersion
	}
	if config.MaxPacketSize == 0 {
		config.MaxPacketSize = quic.DefaultMaxDatagramSize
	}
	if config.MaxPacketSize < quic.DefaultMaxDatagramSize || config.MaxPacketSize > quic.MaxUDPPayloadSize {
		return nil, quic.ErrPacketSize
	}
	if config.IdleTimeout < 0 {
		return nil, ErrServerConfig
	}
	if config.IdleTimeout == 0 {
		config.IdleTimeout = 30 * time.Second
	}
	if config.IdleTimeout < time.Millisecond {
		return nil, ErrServerConfig
	}
	if config.MaxConnections <= 0 {
		config.MaxConnections = 4096
	}
	if config.MaxQueuedDatagrams <= 0 {
		config.MaxQueuedDatagrams = 64
	}
	if config.MaxGlobalQueuedDatagrams <= 0 {
		config.MaxGlobalQueuedDatagrams = 8192
	}
	if config.MaxServerBufferedBytes <= 0 {
		config.MaxServerBufferedBytes = 64 << 20
	}
	if config.MaxHandshakesPerIPPerSecond <= 0 {
		config.MaxHandshakesPerIPPerSecond = 32
	}
	if config.Handler == nil {
		config.Handler = http.DefaultServeMux
	}
	server := &Server{
		conn:      conn,
		writeSock: newECNSocket(conn),
		cfg:       config,
		byCID:     make(map[string]*serverConnection),
		active:    make(map[*serverConnection]struct{}),
		ipRates:   make(map[string]ipRateEntry),
	}
	server.datagramPool.New = func() any { return make([]byte, config.MaxPacketSize) }
	if _, err := rand.Read(server.retryKey[:]); err != nil {
		return nil, err
	}
	if _, err := rand.Read(server.resetKey[:]); err != nil {
		return nil, err
	}
	return server, nil
}

// ListenAndServe opens a UDP socket and serves until ctx is canceled or the
// socket fails. The returned server is closed before this method returns.
func ListenAndServe(ctx context.Context, address string, config ServerConfig) error {
	conn, err := net.ListenPacket("udp", address)
	if err != nil {
		return err
	}
	server, err := NewServer(conn, config)
	if err != nil {
		_ = conn.Close()
		return err
	}
	return server.Serve(ctx)
}

// Serve reads and dispatches datagrams until the context is canceled or the
// underlying socket returns an error.
func (s *Server) Serve(ctx context.Context) error {
	if s == nil || s.conn == nil {
		return ErrServerConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return ErrServerClosed
	}
	if s.serving {
		s.mu.Unlock()
		return ErrServerConfig
	}
	s.serving = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.serving = false
		s.mu.Unlock()
	}()
	serveDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-serveDone:
		}
	}()
	defer close(serveDone)
	ecnSock := s.writeSock
	buffer := make([]byte, s.cfg.MaxPacketSize+1)
	for {
		n, addr, ecn, err := ecnSock.ReadFrom(buffer)
		if err != nil {
			s.mu.Lock()
			wasClosed := s.closing
			s.mu.Unlock()
			s.Close()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if wasClosed {
				return ErrServerClosed
			}
			return err
		}
		if n == 0 || n > s.cfg.MaxPacketSize {
			continue
		}
		s.dispatch(serverDatagram{data: buffer[:n], addr: addr, ecn: ecn})
	}
}

// Shutdown gracefully drains active HTTP/3 connections by sending GOAWAY on
// each connection, waiting up to ctx's deadline for in-flight requests to
// complete, and then closing the server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	s.closing = true
	connections := make([]*serverConnection, 0, len(s.active))
	for conn := range s.active {
		connections = append(connections, conn)
	}
	s.mu.Unlock()

	var wg sync.WaitGroup
	for _, conn := range connections {
		if conn.h3 == nil {
			continue
		}
		wg.Add(1)
		go func(c *serverConnection) {
			defer wg.Done()
			_ = c.h3.Shutdown(ctx)
		}(conn)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	closeErr := s.Close()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return closeErr
}

// Close stops admission, closes the socket, and waits for connection actors.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.close.Do(func() {
		s.mu.Lock()
		s.closing = true
		connections := make([]*serverConnection, 0, len(s.active))
		for conn := range s.active {
			connections = append(connections, conn)
		}
		s.byCID = make(map[string]*serverConnection)
		s.active = make(map[*serverConnection]struct{})
		s.mu.Unlock()
		s.closeErr = s.conn.Close()
		for _, conn := range connections {
			conn.shutdown()
		}
		s.wg.Wait()
	})
	return s.closeErr
}

func (s *Server) dispatch(packet serverDatagram) {
	var header quic.PacketHeader
	if packet.data[0]&0x80 != 0 {
		parsed, err := quic.ParsePacketHeader(packet.data)
		if err != nil {
			if errors.Is(err, quic.ErrUnsupportedVersion) && len(packet.data) >= quic.DefaultMaxDatagramSize {
				response, buildErr := quic.AppendVersionNegotiationPacket(
					nil, parsed.SourceConnectionID, parsed.DestinationConnectionID, s.cfg.Version,
				)
				if buildErr == nil && len(response) <= len(packet.data) {
					_, _ = s.conn.WriteTo(response, packet.addr)
				}
			}
			return
		}
		header = parsed
	} else {
		if len(packet.data) < 1+serverCIDLength || packet.data[0]&0x40 == 0 {
			return
		}
		header = quic.PacketHeader{Type: quic.PacketShortHeader, DestinationConnectionID: packet.data[1 : 1+serverCIDLength]}
	}
	key := string(header.DestinationConnectionID)
	s.mu.Lock()
	conn := s.byCID[key]
	if conn == nil && header.Type == quic.PacketInitial {
		conn = s.newConnectionLocked(header, packet)
	}
	if conn == nil && header.Type == quic.PacketShortHeader && len(packet.data) >= 41 && !s.closing {
		if token, err := quic.StatelessResetToken(s.resetKey[:], header.DestinationConnectionID); err == nil {
			maxReset := len(packet.data) - 1
			if maxReset > 64 {
				maxReset = 64
			}
			if resetPkt, err := quic.AppendStatelessReset(nil, token, maxReset); err == nil && len(resetPkt) < len(packet.data) {
				_, _ = s.conn.WriteTo(resetPkt, packet.addr)
				s.resetsSent.Add(1)
			}
		}
	}
	if conn != nil {
		datagramBytes := int64(len(packet.data))
		queuedBytes := s.queuedBytes.Load()
		if len(conn.incoming) < cap(conn.incoming) &&
			s.queuedDatagrams.Load() < int64(s.cfg.MaxGlobalQueuedDatagrams) &&
			datagramBytes <= s.cfg.MaxServerBufferedBytes &&
			queuedBytes <= s.cfg.MaxServerBufferedBytes-datagramBytes {
			// Reserve before publishing the datagram to the actor; it can receive
			// and release the reservation immediately after the channel send.
			s.queuedDatagrams.Add(1)
			s.queuedBytes.Add(datagramBytes)
			queuedPacket := packet
			queuedPacket.data = s.cloneDatagram(packet.data)
			select {
			case conn.incoming <- queuedPacket:
			default:
				s.queuedDatagrams.Add(-1)
				s.queuedBytes.Add(-datagramBytes)
				s.releaseDatagram(queuedPacket.data)
			}
		}
	}
	s.mu.Unlock()
}

// cloneDatagram transfers packet ownership into reusable server storage.
func (s *Server) cloneDatagram(data []byte) []byte {
	buffer := s.datagramPool.Get().([]byte)
	if cap(buffer) < len(data) {
		buffer = make([]byte, len(data))
	}
	buffer = buffer[:len(data)]
	copy(buffer, data)
	return buffer
}

func (s *Server) releaseDatagram(data []byte) {
	if data == nil {
		return
	}
	// The unused tail is already clear: New returns zeroed storage, and every
	// prior owner cleared all bytes it wrote before returning the full buffer.
	clear(data)
	s.datagramPool.Put(data[:cap(data)])
}

func (s *Server) allowHandshakeIPLocked(addr net.Addr, now time.Time) bool {
	if addr == nil {
		return false
	}
	if s.cfg.MaxHandshakesPerIPPerSecond <= 0 {
		return true
	}
	ipKey := addr.String()
	if host, _, err := net.SplitHostPort(ipKey); err == nil {
		ipKey = host
	}
	sec := now.Unix()
	if len(s.ipRates) >= maxTrackedHandshakeIPs && s.ipRatesPrunedAt != sec {
		s.ipRatesPrunedAt = sec
		for k, entry := range s.ipRates {
			if entry.windowSec != sec {
				delete(s.ipRates, k)
			}
		}
	}
	if _, tracked := s.ipRates[ipKey]; !tracked && len(s.ipRates) >= maxTrackedHandshakeIPs {
		return false
	}
	entry := s.ipRates[ipKey]
	if entry.windowSec != sec {
		entry = ipRateEntry{windowSec: sec, count: 0}
	}
	if entry.count >= s.cfg.MaxHandshakesPerIPPerSecond {
		return false
	}
	entry.count++
	s.ipRates[ipKey] = entry
	return true
}

func (s *Server) newConnectionLocked(header quic.PacketHeader, first serverDatagram) *serverConnection {
	if s.closing || len(s.active) >= s.cfg.MaxConnections || header.Version != s.cfg.Version ||
		header.Type != quic.PacketInitial || len(header.DestinationConnectionID) == 0 ||
		len(header.SourceConnectionID) == 0 || len(first.data) < quic.DefaultMaxDatagramSize {
		return nil
	}
	if !s.allowHandshakeIPLocked(first.addr, time.Now()) {
		s.rateLimited.Add(1)
		return nil
	}
	originalCID := append([]byte(nil), header.DestinationConnectionID...)
	var retryCID []byte
	if s.cfg.RequireRetry {
		if len(header.Token) == 0 {
			if s.sendRetryLocked(header, first) == nil {
				s.retriesSent.Add(1)
			}
			return nil
		}
		if s.validateNewToken(header.Token, first.addr) {
			// Valid NEW_TOKEN bypasses Retry round-trip.
			retryCID = nil
		} else {
			var peerCID []byte
			var ok bool
			originalCID, retryCID, peerCID, ok = s.decodeRetryToken(header.Token, first.addr, header.Version)
			if !ok || !hmac.Equal(retryCID, header.DestinationConnectionID) ||
				!hmac.Equal(peerCID, header.SourceConnectionID) {
				return nil
			}
		}
	} else if len(header.Token) != 0 {
		// Accept valid NEW_TOKEN address-validation tokens issued by this server.
		if !s.validateNewToken(header.Token, first.addr) {
			return nil
		}
	}
	localCID := make([]byte, serverCIDLength)
	for attempts := 0; attempts < 4; attempts++ {
		if _, err := rand.Read(localCID); err != nil {
			return nil
		}
		if string(localCID) != string(header.DestinationConnectionID) && s.byCID[string(localCID)] == nil {
			break
		}
		if attempts == 3 {
			return nil
		}
	}
	if len(localCID) != serverCIDLength {
		return nil
	}
	parameters := quic.DefaultServerTransportParameters()
	parameters.MaxUDPPayloadSize = uint64(s.cfg.MaxPacketSize)
	parameters.MaxIdleTimeout = uint64(s.cfg.IdleTimeout / time.Millisecond)
	parameters.DisableActiveMigration = !s.cfg.EnableActiveMigration
	parameters.OriginalDestinationConnectionID = originalCID
	parameters.InitialSourceConnectionID = append([]byte(nil), localCID...)
	if token, err := quic.StatelessResetToken(s.resetKey[:], localCID); err == nil {
		parameters.StatelessResetToken = token
	}
	if len(retryCID) > 0 {
		parameters.RetrySourceConnectionID = append([]byte(nil), retryCID...)
	}
	parameterBytes, err := quic.AppendTransportParameters(parameters)
	if err != nil {
		return nil
	}
	tlsHandshake, err := quic.NewServerTLSHandshake(s.cfg.TLSConfig, s.cfg.Version, parameterBytes)
	if err != nil {
		return nil
	}
	streams, err := quic.NewStreamManager(quic.StreamManagerConfig{
		IsClient:                       false,
		InitialMaxData:                 parameters.InitialMaxData,
		InitialMaxStreamDataBidiLocal:  parameters.InitialMaxStreamDataBidiLocal,
		InitialMaxStreamDataBidiRemote: parameters.InitialMaxStreamDataBidiRemote,
		InitialMaxStreamDataUni:        parameters.InitialMaxStreamDataUni,
		InitialMaxStreamsBidi:          parameters.InitialMaxStreamsBidi,
		InitialMaxStreamsUni:           parameters.InitialMaxStreamsUni,
		MaxBufferedConnection:          s.cfg.MaxBufferedConnection,
		MaxTrackedStreams:              s.cfg.MaxTrackedStreams,
	})
	if err != nil {
		_ = tlsHandshake.Close()
		return nil
	}
	core, err := quic.NewConnectionCore(quic.ConnectionCoreConfig{
		Version: s.cfg.Version, DestinationCIDLength: serverCIDLength,
		ActiveConnectionIDLimit: parameters.ActiveConnectionIDLimit,
		TLS:                     tlsHandshake, ReceiveStreams: streams, MaxDatagramSize: s.cfg.MaxPacketSize,
	})
	if err != nil {
		_ = tlsHandshake.Close()
		return nil
	}
	if err := core.InstallInitialKeys(header.DestinationConnectionID); err != nil {
		_ = core.Close()
		return nil
	}
	scheduler, err := quic.NewPacketScheduler(quic.PacketSchedulerConfig{
		Core: core, Version: s.cfg.Version,
		DestinationConnectionID: header.SourceConnectionID,
		SourceConnectionID:      localCID,
		MaxPacketSize:           s.cfg.MaxPacketSize,
	})
	if err != nil {
		_ = core.Close()
		return nil
	}
	conn := &serverConnection{
		server: s, core: core, sched: scheduler,
		serverCID: append([]byte(nil), localCID...),
		localCIDs: map[uint64][]byte{0: append([]byte(nil), localCID...)},
		original:  append([]byte(nil), header.DestinationConnectionID...),
		peerCID:   append([]byte(nil), header.SourceConnectionID...), remote: first.addr,
		incoming: make(chan serverDatagram, s.cfg.MaxQueuedDatagrams), wake: make(chan struct{}, 1), done: make(chan struct{}),
		protocolErr: make(chan error, 1),
		validated:   len(retryCID) != 0 || len(header.Token) != 0, lastActivity: time.Now(),
	}
	h3, err := NewServerConn(core, ServerConnConfig{
		Handler: s.cfg.Handler, MaxConcurrentRequests: s.cfg.MaxConcurrentRequests,
		EnableConnectProtocol: s.cfg.EnableConnectProtocol,
		RemoteAddr:            first.addr.String(),
		OnWriteReady: func() {
			select {
			case conn.wake <- struct{}{}:
			default:
			}
		},
		OnError: func(err error) {
			select {
			case conn.protocolErr <- err:
			case <-conn.done:
			default:
			}
		},
	})
	if err != nil {
		_ = core.Close()
		return nil
	}
	conn.h3 = h3
	s.byCID[string(localCID)] = conn
	s.byCID[string(header.DestinationConnectionID)] = conn
	s.active[conn] = struct{}{}
	s.totalConns.Add(1)
	s.wg.Add(1)
	go conn.run()
	return conn
}

const retryTokenLifetime = 10 * time.Minute

func (s *Server) sendRetryLocked(header quic.PacketHeader, first serverDatagram) error {
	retryCID := make([]byte, serverCIDLength)
	for attempt := 0; attempt < 4; attempt++ {
		if _, err := rand.Read(retryCID); err != nil {
			return err
		}
		if string(retryCID) != string(header.DestinationConnectionID) && s.byCID[string(retryCID)] == nil {
			break
		}
		if attempt == 3 {
			return quic.ErrConnectionState
		}
	}
	token, err := s.encodeRetryToken(header.Version, header.DestinationConnectionID, retryCID, header.SourceConnectionID, first.addr.String(), time.Now())
	if err != nil {
		return err
	}
	packet, err := quic.AppendRetryPacket(nil, header.Version, header.SourceConnectionID, retryCID, header.DestinationConnectionID, token)
	if err != nil {
		return err
	}
	if len(packet) > len(first.data) {
		return nil
	}
	n, err := s.conn.WriteTo(packet, first.addr)
	if err != nil {
		return err
	}
	if n != len(packet) {
		return io.ErrShortWrite
	}
	return nil
}

func (s *Server) encodeRetryToken(version uint32, originalCID, retryCID, peerCID []byte, address string, now time.Time) ([]byte, error) {
	if len(originalCID) == 0 || len(originalCID) > quic.MaxConnectionIDLength ||
		len(retryCID) == 0 || len(retryCID) > quic.MaxConnectionIDLength ||
		len(peerCID) == 0 || len(peerCID) > quic.MaxConnectionIDLength || len(address) > 65535 {
		return nil, ErrServerConfig
	}
	token := make([]byte, 0, 4+8+4+1+len(originalCID)+1+len(retryCID)+1+len(peerCID)+2+len(address)+sha256.Size)
	token = append(token, 'F', 'H', 'R', 1)
	token = binary.BigEndian.AppendUint64(token, uint64(now.Unix()))
	token = binary.BigEndian.AppendUint32(token, version)
	token = append(token, byte(len(originalCID)))
	token = append(token, originalCID...)
	token = append(token, byte(len(retryCID)))
	token = append(token, retryCID...)
	token = append(token, byte(len(peerCID)))
	token = append(token, peerCID...)
	token = binary.BigEndian.AppendUint16(token, uint16(len(address)))
	token = append(token, address...)
	mac := hmac.New(sha256.New, s.retryKey[:])
	_, _ = mac.Write(token)
	return mac.Sum(token), nil
}

func (s *Server) decodeRetryToken(token []byte, address net.Addr, version uint32) ([]byte, []byte, []byte, bool) {
	const fixed = 4 + 8 + 4 + 1 + 1 + 1 + 2 + sha256.Size
	if address == nil || len(token) < fixed || string(token[:4]) != "FHR\x01" {
		return nil, nil, nil, false
	}
	p := 4
	issued := binary.BigEndian.Uint64(token[p : p+8])
	p += 8
	tokenVersion := binary.BigEndian.Uint32(token[p : p+4])
	p += 4
	originalLen := int(token[p])
	p++
	if originalLen == 0 || originalLen > quic.MaxConnectionIDLength || len(token)-p < originalLen+1+2+sha256.Size {
		return nil, nil, nil, false
	}
	originalCID := append([]byte(nil), token[p:p+originalLen]...)
	p += originalLen
	retryLen := int(token[p])
	p++
	if retryLen == 0 || retryLen > quic.MaxConnectionIDLength || len(token)-p < retryLen+1+2+sha256.Size {
		return nil, nil, nil, false
	}
	retryCID := append([]byte(nil), token[p:p+retryLen]...)
	p += retryLen
	peerLen := int(token[p])
	p++
	if peerLen == 0 || peerLen > quic.MaxConnectionIDLength || len(token)-p < peerLen+2+sha256.Size {
		return nil, nil, nil, false
	}
	peerCID := append([]byte(nil), token[p:p+peerLen]...)
	p += peerLen
	addressLen := int(binary.BigEndian.Uint16(token[p : p+2]))
	p += 2
	if len(token)-p != addressLen+sha256.Size || tokenVersion != version ||
		string(token[p:p+addressLen]) != address.String() {
		return nil, nil, nil, false
	}
	issuedAt := time.Unix(int64(issued), 0)
	now := time.Now()
	if issuedAt.After(now.Add(time.Minute)) || now.Sub(issuedAt) > retryTokenLifetime {
		return nil, nil, nil, false
	}
	mac := hmac.New(sha256.New, s.retryKey[:])
	_, _ = mac.Write(token[:len(token)-sha256.Size])
	if !hmac.Equal(mac.Sum(nil), token[len(token)-sha256.Size:]) {
		return nil, nil, nil, false
	}
	return originalCID, retryCID, peerCID, true
}

func (c *serverConnection) shutdown() {
	c.stopOnce.Do(func() { close(c.done) })
}

func (c *serverConnection) run() {
	defer c.server.wg.Done()
	defer func() {
		c.stopOnce.Do(func() { close(c.done) })
		c.h3.Close()
		_ = c.core.Close()
		c.server.mu.Lock()
		for cid, current := range c.server.byCID {
			if current == c {
				delete(c.server.byCID, cid)
			}
		}
		delete(c.server.active, c)
		c.server.mu.Unlock()
		for {
			select {
			case pkt := <-c.incoming:
				c.server.queuedDatagrams.Add(-1)
				c.server.queuedBytes.Add(-int64(len(pkt.data)))
				c.server.releaseDatagram(pkt.data)
			default:
				return
			}
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	initialEvents, err := c.core.Start(ctx)
	if err != nil {
		return
	}
	if c.processEvents(initialEvents, nil) != nil || c.flush() != nil {
		return
	}
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		deadline, _, hasDeadline := c.core.NextLossDetectionTimeout()
		idleDeadline := c.lastActivity.Add(c.effectiveIdleTimeout())
		if !hasDeadline || idleDeadline.Before(deadline) {
			deadline, hasDeadline = idleDeadline, true
		}
		if pacingDelay := c.core.PacingDelay(time.Now()); pacingDelay > 0 {
			pacingDeadline := time.Now().Add(pacingDelay)
			if !hasDeadline || pacingDeadline.Before(deadline) {
				deadline, hasDeadline = pacingDeadline, true
			}
		}
		if c.hasPendingMigration && !c.pendingMigrationDeadline.IsZero() &&
			(!hasDeadline || c.pendingMigrationDeadline.Before(deadline)) {
			deadline, hasDeadline = c.pendingMigrationDeadline, true
		}
		var timerC <-chan time.Time
		if hasDeadline {
			delay := time.Until(deadline)
			if delay < 0 {
				delay = 0
			}
			timer.Reset(delay)
			timerC = timer.C
		}
		select {
		case <-c.done:
			return
		case protocolErr := <-c.protocolErr:
			if protocolErr != nil {
				c.enterClosing(true, ErrorCodeFor(protocolErr), protocolErr.Error(), timer)
			}
			return
		case packet := <-c.incoming:
			if !c.processQueuedDatagram(packet, timer) {
				return
			}
		case <-c.wake:
			if c.flush() != nil {
				return
			}
		case <-timerC:
			now := time.Now()
			if !now.Before(c.lastActivity.Add(c.effectiveIdleTimeout())) {
				return
			}
			if c.hasPendingMigration && !c.pendingMigrationDeadline.IsZero() && !now.Before(c.pendingMigrationDeadline) {
				if c.pendingMigrationAttempts >= 3 {
					c.clearPendingMigration()
				} else {
					c.sendPendingMigrationChallenge()
				}
			}
			timeout, _, fired, timeoutErr := c.core.HandleLossDetectionTimeout(now)
			if timeoutErr != nil {
				return
			}
			if fired && timeout.Kind == quic.RecoveryTimeoutPTO {
				if c.core.QueueProbe(timeout.Space) == nil {
					prepared, ok, prepareErr := c.sched.PrepareProbe(timeout.Space, time.Now())
					if prepareErr != nil {
						return
					}
					if ok {
						if sendErr := c.sendPrepared(prepared); sendErr != nil && !errors.Is(sendErr, errAmplificationBlocked) {
							return
						}
					}
				}
			}
			if c.flush() != nil {
				return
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

func (c *serverConnection) processQueuedDatagram(packet serverDatagram, timer *time.Timer) bool {
	defer c.server.releaseDatagram(packet.data)
	c.server.queuedDatagrams.Add(-1)
	c.server.queuedBytes.Add(-int64(len(packet.data)))
	candidatePath := !samePacketAddr(packet.addr, c.remote)
	if candidatePath {
		if !c.server.cfg.EnableActiveMigration || !c.validated {
			return true
		}
	} else {
		c.received += int64(len(packet.data))
	}
	return c.processIncomingPacket(packet, candidatePath, timer)
}

func (c *serverConnection) processIncomingPacket(packet serverDatagram, candidatePath bool, timer *time.Timer) bool {
	previousEvents := c.eventScratch
	previousResult := c.resultScratch
	result, events, processErr := c.core.ProcessDatagramWithBuffers(packet.data, time.Now(), previousEvents, previousResult)
	c.eventScratch = events
	c.resultScratch = result
	defer func() {
		clear(events)
		if cap(events) <= maxReusableConnectionEvents {
			c.eventScratch = events[:0]
		} else {
			c.eventScratch = previousEvents[:0]
		}
		c.resultScratch = reusableDatagramResult(c.resultScratch, previousResult)
	}()
	if packet.ecn != 0 && result.AuthenticatedPackets != 0 {
		for _, pt := range result.AuthenticatedTypes {
			switch pt {
			case quic.PacketInitial:
				c.core.RecordECN(quic.PacketNumberSpaceInitial, packet.ecn)
			case quic.PacketHandshake:
				c.core.RecordECN(quic.PacketNumberSpaceHandshake, packet.ecn)
			case quic.PacketShortHeader:
				c.core.RecordECN(quic.PacketNumberSpaceApplication, packet.ecn)
			}
		}
	}
	if result.AuthenticatedPackets == 0 && len(packet.data) > 0 && packet.data[0]&0x80 == 0 && c.core.CheckStatelessReset(packet.data) {
		c.drainLoop(timer)
		return false
	}
	if result.AuthenticatedPackets != 0 {
		c.lastActivity = time.Now()
		c.sentSinceReceive = false
		if candidatePath {
			c.initiatePathChallenge(packet.addr, int64(len(packet.data)))
		}
	}
	if result.AuthenticatedPackets != 0 {
		for _, packetType := range result.AuthenticatedTypes {
			if packetType == quic.PacketHandshake || packetType == quic.PacketShortHeader {
				c.validated = true
				break
			}
		}
	}
	if errors.Is(processErr, quic.ErrAuthenticatedPacket) {
		c.enterClosing(false, quic.TransportErrorCodeFor(processErr), processErr.Error(), timer)
		return false
	}
	if c.core.State() == quic.ConnectionStateDraining {
		c.drainLoop(timer)
		return false
	}
	if c.core.CloseError() != nil {
		return false
	}
	if procErr := c.processEvents(events, packet.addr); procErr != nil {
		c.enterClosing(true, ErrorCodeFor(procErr), procErr.Error(), timer)
		return false
	}
	return c.flush() == nil
}

func (c *serverConnection) processEvents(events []quic.ConnectionEvent, source net.Addr) error {
	for _, event := range events {
		if event.Kind == quic.ConnectionReady && !c.startedHTTP {
			c.h3.SetTLSState(event.State)
			if err := c.h3.Start(); err != nil {
				return err
			}
			c.startedHTTP = true
			c.server.handshakesOK.Add(1)
			c.issueSpareCID()
			c.issueNewToken()
		}
		if event.Kind == quic.ConnectionRecovery {
			c.sched.OnRecovery(event.Recovery)
		}
		if event.Kind == quic.ConnectionFrameReceived {
			switch event.Frame.Type {
			case uint64(quic.FrameRetireConnectionID):
				if event.Frame.Sequence > c.highestLocalCIDSequence {
					return quic.ErrProtocolViolation
				}
				if cid, ok := c.localCIDs[event.Frame.Sequence]; ok &&
					bytes.Equal(cid, event.PacketDestinationCID) {
					return quic.ErrProtocolViolation
				}
				if c.retireLocalCID(event.Frame.Sequence) {
					c.issueSpareCID()
				}
			case uint64(quic.FramePathResponse):
				if c.hasPendingMigration && source != nil && c.pendingMigrationAddr != nil &&
					source.String() == c.pendingMigrationAddr.String() && len(event.Frame.Data) == 8 &&
					hmac.Equal(event.Frame.Data, c.pendingMigrationChallenge[:]) {
					if err := c.core.ResetRecoveryForPath(); err != nil {
						return err
					}
					c.remote = c.pendingMigrationAddr
					c.clearPendingMigration()
					c.sched.ResetPLPMTUD()
				}
			case uint64(quic.FramePathChallenge):
				if source != nil && len(event.Frame.Data) == 8 {
					var challenge [8]byte
					copy(challenge[:], event.Frame.Data)
					if wire, err := quic.AppendPathFrame(nil, quic.FramePathResponse, challenge); err == nil {
						if err := c.sendPathPacketTo(source, wire); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	if c.startedHTTP {
		return c.h3.HandleConnectionEvents(events)
	}
	return nil
}

func clientIPBytes(addr net.Addr) []byte {
	if addr == nil {
		return nil
	}
	host := addr.String()
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return []byte(host)
}

func (s *Server) validateNewToken(token []byte, addr net.Addr) bool {
	if len(token) < 2 || token[0] != 'N' || token[1] != 'T' {
		return false
	}
	_, err := quic.OpenRetryToken(s.retryKey[:], token[2:], clientIPBytes(addr), []byte("new-token"), time.Now(), retryTokenLifetime)
	return err == nil
}

func (c *serverConnection) issueNewToken() {
	sealed, err := quic.SealRetryToken(c.server.retryKey[:], clientIPBytes(c.remote), []byte("new-token"), []byte("new-token"), time.Now())
	if err != nil {
		return
	}
	token := append([]byte{'N', 'T'}, sealed...)
	if wire, err := quic.AppendNewTokenFrame(nil, token); err == nil {
		_, _ = c.core.ApplicationQueue().Enqueue(wire)
	}
}

func (c *serverConnection) issueSpareCID() {
	sequence := c.highestLocalCIDSequence + 1
	if sequence > quic.MaxVarint {
		return
	}
	peerLimit := uint64(2)
	if parameters, ok := c.core.PeerTransportParameters(); ok && parameters.ActiveConnectionIDLimit != 0 {
		peerLimit = parameters.ActiveConnectionIDLimit
	}
	if uint64(len(c.localCIDs)) >= peerLimit {
		return
	}
	cid := make([]byte, serverCIDLength)
	if _, err := rand.Read(cid); err != nil {
		return
	}
	token, err := quic.StatelessResetToken(c.server.resetKey[:], cid)
	if err != nil {
		return
	}
	c.server.mu.Lock()
	if c.server.closing || c.server.byCID[string(cid)] != nil {
		c.server.mu.Unlock()
		return
	}
	c.server.byCID[string(cid)] = c
	c.server.mu.Unlock()
	wire, err := quic.AppendNewConnectionIDFrame(nil, sequence, 0, cid, token)
	if err == nil {
		_, err = c.core.ApplicationQueue().Enqueue(wire)
	}
	if err != nil {
		c.server.mu.Lock()
		if c.server.byCID[string(cid)] == c {
			delete(c.server.byCID, string(cid))
		}
		c.server.mu.Unlock()
		return
	}
	c.localCIDs[sequence] = cid
	c.highestLocalCIDSequence = sequence
}

func (c *serverConnection) retireLocalCID(seq uint64) bool {
	cid, ok := c.localCIDs[seq]
	if !ok {
		return false
	}
	delete(c.localCIDs, seq)
	c.server.mu.Lock()
	if c.server.byCID[string(cid)] == c {
		delete(c.server.byCID, string(cid))
	}
	c.server.mu.Unlock()
	return true
}

func (c *serverConnection) initiatePathChallenge(addr net.Addr, receivedBytes int64) {
	if addr == nil || receivedBytes <= 0 {
		return
	}
	if !c.hasPendingMigration || c.pendingMigrationAddr == nil || c.pendingMigrationAddr.String() != addr.String() {
		if _, err := rand.Read(c.pendingMigrationChallenge[:]); err != nil {
			return
		}
		c.pendingMigrationAddr = addr
		c.pendingMigrationReceived = 0
		c.pendingMigrationSent = 0
		c.pendingMigrationDeadline = time.Time{}
		c.pendingMigrationAttempts = 0
		c.hasPendingMigration = true
	}
	c.pendingMigrationReceived += receivedBytes
	if c.pendingMigrationAttempts > 0 && time.Now().Before(c.pendingMigrationDeadline) {
		return
	}
	c.sendPendingMigrationChallenge()
}

func (c *serverConnection) sendPendingMigrationChallenge() {
	if !c.hasPendingMigration || c.pendingMigrationAddr == nil || c.pendingMigrationAttempts >= 3 {
		return
	}
	wire, err := quic.AppendPathFrame(nil, quic.FramePathChallenge, c.pendingMigrationChallenge)
	if err != nil {
		return
	}
	sentBefore := c.pendingMigrationSent
	if err := c.sendPathPacketTo(c.pendingMigrationAddr, wire); err != nil || c.pendingMigrationSent == sentBefore {
		// The packet may be blocked by congestion control or the path's
		// anti-amplification budget. Arm a retry even when nothing was sent;
		// otherwise a quiet candidate path can remain pending forever.
		c.pendingMigrationDeadline = time.Now().Add(c.core.ProbeTimeout())
		return
	}
	c.pendingMigrationAttempts++
	c.pendingMigrationDeadline = time.Now().Add(c.core.ProbeTimeout())
}

func (c *serverConnection) clearPendingMigration() {
	c.pendingMigrationAddr = nil
	c.pendingMigrationChallenge = [8]byte{}
	c.pendingMigrationReceived = 0
	c.pendingMigrationSent = 0
	c.pendingMigrationDeadline = time.Time{}
	c.pendingMigrationAttempts = 0
	c.hasPendingMigration = false
}

func (c *serverConnection) sendPathPacketTo(addr net.Addr, wire []byte) error {
	if addr == nil {
		return ErrServerConfig
	}
	prepared, ok, err := c.sched.PreparePathPacket(wire, time.Now())
	if err != nil || !ok {
		return err
	}
	candidatePath := addr != nil && !samePacketAddr(addr, c.remote)
	if candidatePath && (!c.hasPendingMigration || c.pendingMigrationAddr == nil ||
		c.pendingMigrationAddr.String() != addr.String() ||
		c.pendingMigrationSent+int64(len(prepared.Datagram)) > 3*c.pendingMigrationReceived) {
		return c.sched.AbandonUnsent(prepared)
	}
	n, ecn, err := c.writeDatagram(prepared.Datagram, addr)
	if err != nil || n != len(prepared.Datagram) {
		_ = c.sched.AbandonWithECN(prepared, ecn)
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	if err := c.sched.CommitWithECN(prepared, time.Now(), ecn); err != nil {
		return err
	}
	if candidatePath {
		c.pendingMigrationSent += int64(n)
	} else {
		c.sent += int64(n)
	}
	if prepared.AckEliciting() && !c.sentSinceReceive {
		c.lastActivity = time.Now()
		c.sentSinceReceive = true
	}
	return nil
}

func (c *serverConnection) enterClosing(app bool, code uint64, reason string, timer *time.Timer) {
	now := time.Now()
	closeFrame, err := c.core.CloseWithError(app, code, 0, reason, now)
	if err == nil && len(closeFrame) > 0 {
		if pkt, perr := c.sched.PrepareClosePacket(closeFrame); perr == nil {
			if c.validated || c.sent+int64(len(pkt)) <= 3*c.received {
				_, _ = c.server.conn.WriteTo(pkt, c.remote)
				c.sent += int64(len(pkt))
			}
		}
	}
	c.drainLoop(timer)
}

func (c *serverConnection) drainLoop(timer *time.Timer) {
	closePktSent := 0
	for {
		now := time.Now()
		if c.core.DrainExpired(now) {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(50 * time.Millisecond)
		select {
		case <-c.done:
			return
		case pkt := <-c.incoming:
			c.server.queuedDatagrams.Add(-1)
			c.server.queuedBytes.Add(-int64(len(pkt.data)))
			// In Closing (not Draining), respond with CONNECTION_CLOSE at most a
			// bounded number of times so late packets get notified without amplification.
			if c.core.State() == quic.ConnectionStateClosing && closePktSent < 4 {
				if frame, err := c.core.CloseWithError(false, 0x00, 0, "", now); err == nil && len(frame) > 0 {
					if closeDatagram, perr := c.sched.PrepareClosePacket(frame); perr == nil &&
						(c.validated || c.sent+int64(len(closeDatagram)) <= 3*c.received) {
						_, _ = c.server.conn.WriteTo(closeDatagram, c.remote)
						c.sent += int64(len(closeDatagram))
						closePktSent++
					}
				}
			}
		case <-timer.C:
		}
	}
}

func (c *serverConnection) flush() error {
	for packets := 0; packets < 16; packets++ {
		prepared, ok, err := c.sched.PrepareCoalesced(time.Now())
		if err != nil {
			return err
		}
		if !ok {
			if c.startedHTTP && c.validated {
				probe, pok, perr := c.sched.PrepareMTUProbe(time.Now())
				if perr != nil {
					return perr
				}
				if pok {
					if sendErr := c.sendPrepared(probe); sendErr != nil && !errors.Is(sendErr, errAmplificationBlocked) {
						return sendErr
					}
				}
			}
			return nil
		}
		if prepared.AckEliciting() && c.core.PacingDelay(time.Now()) > 0 {
			return c.sched.AbandonUnsent(prepared)
		}
		if err := c.sendPrepared(prepared); err != nil {
			if errors.Is(err, errAmplificationBlocked) {
				return nil
			}
			return err
		}
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return nil
}

func (c *serverConnection) sendPrepared(prepared *quic.PreparedPacket) error {
	if !c.validated && c.sent+int64(len(prepared.Datagram)) > 3*c.received {
		if err := c.sched.AbandonUnsent(prepared); err != nil {
			return err
		}
		return errAmplificationBlocked
	}
	n, ecn, err := c.writeDatagram(prepared.Datagram, c.remote)
	if err != nil {
		_ = c.sched.AbandonWithECN(prepared, ecn)
		return err
	}
	if n != len(prepared.Datagram) {
		_ = c.sched.AbandonWithECN(prepared, ecn)
		return io.ErrShortWrite
	}
	c.sent += int64(n)
	if prepared.AckEliciting() && !c.sentSinceReceive {
		c.lastActivity = time.Now()
		c.sentSinceReceive = true
	}
	return c.sched.CommitWithECN(prepared, time.Now(), ecn)
}

func (c *serverConnection) effectiveIdleTimeout() time.Duration {
	idleTimeout := c.server.cfg.IdleTimeout
	parameters, ok := c.core.PeerTransportParameters()
	if !ok || parameters.MaxIdleTimeout == 0 {
		return idleTimeout
	}
	maxMillis := uint64((time.Duration(1<<63 - 1)) / time.Millisecond)
	var peerTimeout time.Duration
	if parameters.MaxIdleTimeout > maxMillis {
		peerTimeout = time.Duration(1<<63 - 1)
	} else {
		peerTimeout = time.Duration(parameters.MaxIdleTimeout) * time.Millisecond
	}
	if peerTimeout < idleTimeout {
		idleTimeout = peerTimeout
	}
	minimum := c.core.MinimumIdleTimeout()
	if idleTimeout < minimum {
		return minimum
	}
	return idleTimeout
}

// Addr returns the local UDP address, useful when the server was bound to an
// ephemeral port.
func (s *Server) Addr() net.Addr {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

func (s *Server) String() string {
	if s == nil || s.conn == nil {
		return "http3 server <nil>"
	}
	return fmt.Sprintf("http3 server %s", s.conn.LocalAddr())
}
