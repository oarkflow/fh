package quic

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"sync"
	"time"
)

var (
	ErrConnectionState   = errors.New("quic: invalid connection state")
	ErrEncryptionLevel   = errors.New("quic: frame not permitted at encryption level")
	ErrProtocolViolation = errors.New("quic: protocol violation")
	ErrConnectionIDLimit = errors.New("quic: active connection ID limit exceeded")
	ErrStatelessReset    = errors.New("quic: stateless reset received")
)

const (
	TransportErrorFlowControl        uint64 = 0x03
	TransportErrorStreamLimit        uint64 = 0x04
	TransportErrorStreamState        uint64 = 0x05
	TransportErrorFinalSize          uint64 = 0x06
	TransportErrorFrameEncoding      uint64 = 0x07
	TransportErrorTransportParameter uint64 = 0x08
	TransportErrorConnectionIDLimit  uint64 = 0x09
	TransportErrorProtocolViolation  uint64 = 0x0a
	TransportErrorInternal           uint64 = 0x01
)

// TransportErrorCodeFor maps authenticated QUIC receive errors to their
// transport CONNECTION_CLOSE codes. Unknown connection errors default to
// PROTOCOL_VIOLATION rather than being mislabeled as an application error.
func TransportErrorCodeFor(err error) uint64 {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, ErrConnectionFlowControl), errors.Is(err, ErrStreamFlowControl):
		return TransportErrorFlowControl
	case errors.Is(err, ErrStreamLimit):
		return TransportErrorStreamLimit
	case errors.Is(err, ErrStreamState):
		return TransportErrorStreamState
	case errors.Is(err, ErrStreamFinalSize):
		return TransportErrorFinalSize
	case errors.Is(err, ErrTransportParameter):
		return TransportErrorTransportParameter
	case errors.Is(err, ErrConnectionIDLimit):
		return TransportErrorConnectionIDLimit
	case errors.Is(err, ErrMalformedFrame), errors.Is(err, ErrUnknownFrame), errors.Is(err, ErrMalformedVarint):
		return TransportErrorFrameEncoding
	case errors.Is(err, ErrStreamBufferLimit):
		return TransportErrorInternal
	default:
		return TransportErrorProtocolViolation
	}
}

type ConnectionEventKind uint8

const (
	ConnectionTLSAction ConnectionEventKind = iota + 1
	ConnectionStreamData
	ConnectionStreamReset
	ConnectionRecovery
	ConnectionFrameReceived
	ConnectionReady
)

// ConnectionLifecycleState represents the RFC 9000 connection state machine.
type ConnectionLifecycleState uint8

const (
	ConnectionStateHandshake ConnectionLifecycleState = iota
	ConnectionStateEstablished
	ConnectionStateClosing
	ConnectionStateDraining
	ConnectionStateClosed
)

// ConnectionEvent is emitted after an authenticated packet's frames have been
// applied. Frame payloads are copied so events can safely outlive the packet.
type ConnectionEvent struct {
	Kind                 ConnectionEventKind
	Level                tls.QUICEncryptionLevel
	TLS                  TLSAction
	StreamID             uint64
	Stream               *RecvStream
	Recovery             RecoveryResult
	Frame                Frame
	PacketDestinationCID []byte
	State                tls.ConnectionState
}

type LossDetectionTimeout struct {
	Space PacketNumberSpaceKind
	Kind  RecoveryTimeoutKind
}

type ConnectionCoreConfig struct {
	Version                 uint32
	DestinationCIDLength    int
	ActiveConnectionIDLimit uint64
	TLS                     *TLSHandshake
	ReceiveStreams          *StreamManager
	MaxDatagramSize         int
	MaxReliableQueueBytes   int
	MaxReliableQueueFrames  int
}

// ConnectionCore joins packet authentication, the TLS event adapter, QUIC
// recovery, flow-controlled streams, and retransmission queues. It is the
// serialized protocol state for one connection; UDP scheduling remains with
// the endpoint that owns the socket.
type ConnectionCore struct {
	mu sync.Mutex

	version   uint32
	processor *PacketProcessor
	tls       *TLSHandshake
	streams   *StreamManager

	readKeys      [4]*PacketKey
	writeKeys     [4]*PacketKey
	readKeyPhase  bool
	writeKeyPhase bool
	nextReadKey   *PacketKey
	prevReadKey   *PacketKey
	recovery      [3]*Recovery
	packetNumbers PacketNumberAllocator

	sendFlow             *SendFlowController
	appQueue             *ReliableFrameQueue
	cryptoQueues         [4]*ReliableFrameQueue
	sendStreams          map[uint64]*SendStream
	peerCIDs             map[uint64]peerConnectionID
	peerRetireTo         uint64
	peerActiveCID        uint64
	hasPeerActiveCID     bool
	localCIDLimit        uint64
	peerParameters       *TransportParameters
	peerMaxBidi          uint64
	peerMaxUni           uint64
	peerInitialCID       []byte
	clientOriginalDCID   []byte
	clientRetrySourceCID []byte
	localInitiator       uint64
	nextBidi             uint64
	nextUni              uint64
	initialKeysSet       bool

	started            bool
	ready              bool
	handshakeConfirmed bool
	state              ConnectionLifecycleState
	closeFrame         []byte
	drainDeadline      time.Time
	closed             error
}

type peerConnectionID struct {
	id       []byte
	token    [16]byte
	hasToken bool
}

func NewConnectionCore(config ConnectionCoreConfig) (*ConnectionCore, error) {
	if config.Version != Version1 && config.Version != Version2 || config.TLS == nil || config.ReceiveStreams == nil {
		return nil, ErrConnectionState
	}
	if config.MaxDatagramSize < 0 || config.MaxDatagramSize > MaxUDPPayloadSize {
		return nil, ErrMalformedPacket
	}
	localCIDLimit := config.ActiveConnectionIDLimit
	if localCIDLimit == 0 {
		localCIDLimit = 2
	}
	if localCIDLimit < 2 || localCIDLimit > MaxVarint {
		return nil, ErrTransportParameter
	}
	processor, err := NewPacketProcessor(config.DestinationCIDLength)
	if err != nil {
		return nil, err
	}
	flow, err := NewSendFlowController(0)
	if err != nil {
		return nil, err
	}
	queueBytes, queueFrames := config.MaxReliableQueueBytes, config.MaxReliableQueueFrames
	if queueBytes <= 0 {
		queueBytes = DefaultReliableQueueBytes
	}
	if queueFrames <= 0 {
		queueFrames = DefaultReliableQueueFrames
	}
	localInitiator := uint64(1)
	if config.ReceiveStreams.localInitiator == 0 {
		localInitiator = 0
	}
	c := &ConnectionCore{
		version: config.Version, processor: processor, tls: config.TLS, streams: config.ReceiveStreams,
		sendFlow: flow, appQueue: NewReliableFrameQueue(queueBytes, queueFrames),
		sendStreams:    make(map[uint64]*SendStream),
		peerCIDs:       make(map[uint64]peerConnectionID),
		localCIDLimit:  localCIDLimit,
		localInitiator: localInitiator,
	}
	c.processor.AlternateShortKey = func(PacketHeader) *PacketKey {
		if !c.ready || c.closed != nil {
			return nil
		}
		return c.nextReadKey
	}
	c.recovery[0] = NewRecovery(config.MaxDatagramSize)
	for i := 1; i < len(c.recovery); i++ {
		c.recovery[i] = NewRecovery(config.MaxDatagramSize)
		if err := c.recovery[i].ShareState(c.recovery[0]); err != nil {
			return nil, err
		}
	}
	for i := range c.cryptoQueues {
		c.cryptoQueues[i] = NewReliableFrameQueue(queueBytes, queueFrames)
	}
	return c, nil
}

// Start begins TLS and applies all initial keys and CRYPTO output to the
// connection state. The returned events contain the TLS output for packetizing.
func (c *ConnectionCore) Start(ctx context.Context) ([]ConnectionEvent, error) {
	if c == nil {
		return nil, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || c.started || !c.initialKeysSet {
		return nil, ErrConnectionState
	}
	actions, err := c.tls.Start(ctx)
	if err != nil {
		c.closed = err
		return nil, err
	}
	c.started = true
	events := make([]ConnectionEvent, 0, len(actions))
	if err := c.applyTLSActionsLocked(actions, &events); err != nil {
		c.closed = err
		return nil, err
	}
	return events, nil
}

// InstallInitialKeys derives QUIC Initial packet keys from the client's
// original destination connection ID. Server read keys use the client secret;
// server write keys use the server secret. Call this before Start.
func (c *ConnectionCore) InstallInitialKeys(originalDestinationCID []byte) error {
	if c == nil || len(originalDestinationCID) > MaxConnectionIDLength {
		return ErrMalformedPacket
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.closed != nil || c.initialKeysSet {
		return ErrConnectionState
	}
	client, server, err := InitialKeys(c.version, originalDestinationCID)
	if err != nil {
		return err
	}
	if c.tls != nil && c.tls.isClient {
		c.readKeys[int(tls.QUICEncryptionLevelInitial)] = server
		c.writeKeys[int(tls.QUICEncryptionLevelInitial)] = client
		c.clientOriginalDCID = append([]byte(nil), originalDestinationCID...)
	} else {
		c.readKeys[int(tls.QUICEncryptionLevelInitial)] = client
		c.writeKeys[int(tls.QUICEncryptionLevelInitial)] = server
	}
	c.initialKeysSet = true
	return nil
}

// ApplyRetry replaces the client's Initial packet keys and requeues all
// Initial CRYPTO frames while preserving the Initial packet-number sequence.
// The caller must validate the Retry integrity tag and connection IDs first.
func (c *ConnectionCore) ApplyRetry(retrySourceCID []byte) error {
	if c == nil || len(retrySourceCID) > MaxConnectionIDLength {
		return ErrMalformedPacket
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || !c.started || c.ready || c.tls == nil || !c.tls.isClient || !c.initialKeysSet ||
		bytes.Equal(retrySourceCID, c.clientOriginalDCID) {
		return ErrConnectionState
	}
	client, server, err := InitialKeys(c.version, retrySourceCID)
	if err != nil {
		return err
	}
	c.readKeys[int(tls.QUICEncryptionLevelInitial)] = server
	c.writeKeys[int(tls.QUICEncryptionLevelInitial)] = client
	// Preserve presence separately from length: a valid Retry Source CID may
	// be empty, and nil means that no Retry was received during validation.
	c.clientRetrySourceCID = append([]byte{}, retrySourceCID...)
	c.recovery[PacketNumberSpaceInitial].DiscardPackets()
	c.cryptoQueues[int(tls.QUICEncryptionLevelInitial)].RequeueAll()
	return nil
}

// ProcessDatagram authenticates and applies every packet in a UDP datagram.
// Frame syntax is validated before any frame in an individual packet mutates
// connection state by PacketProcessor. Unauthenticated parse/protection errors
// are returned without closing the connection; authenticated protocol errors
// close it.
func (c *ConnectionCore) ProcessDatagram(datagram []byte, receivedAt time.Time) (DatagramResult, []ConnectionEvent, error) {
	return c.ProcessDatagramWithBuffers(datagram, receivedAt, nil, DatagramResult{})
}

// ProcessDatagramWithBuffer processes a datagram using caller-owned event
// storage. A supplied buffer is cleared before use and must not be used
// concurrently. The returned events remain valid until the caller clears or
// reuses that storage. The core does not retain events.
func (c *ConnectionCore) ProcessDatagramWithBuffer(datagram []byte, receivedAt time.Time, eventBuffer []ConnectionEvent) (DatagramResult, []ConnectionEvent, error) {
	return c.ProcessDatagramWithBuffers(datagram, receivedAt, eventBuffer, DatagramResult{})
}

// ProcessDatagramWithBuffers additionally reuses caller-owned DatagramResult
// slices. The result storage must not be shared concurrently and remains valid
// until the caller clears or reuses it.
func (c *ConnectionCore) ProcessDatagramWithBuffers(datagram []byte, receivedAt time.Time, eventBuffer []ConnectionEvent, resultBuffer DatagramResult) (DatagramResult, []ConnectionEvent, error) {
	var result DatagramResult
	if c == nil {
		return result, nil, ErrConnectionState
	}
	if cap(eventBuffer) == 0 {
		eventBuffer = make([]ConnectionEvent, 0, 8)
	} else {
		clear(eventBuffer[:cap(eventBuffer)])
		eventBuffer = eventBuffer[:0]
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started || c.closed != nil {
		if c.closed != nil {
			return result, eventBuffer, c.closed
		}
		return result, eventBuffer, ErrConnectionState
	}
	events := eventBuffer
	keyFor := func(header PacketHeader) (*PacketKey, PacketNumberSpaceKind) {
		if c.closed != nil {
			return nil, PacketNumberSpaceInitial
		}
		level, space, ok := packetEncryptionLevel(header.Type)
		if !ok {
			return nil, PacketNumberSpaceInitial
		}
		return c.readKeys[int(level)], space
	}
	result, err := c.processor.ProcessDatagramWithBuffers(datagram, receivedAt, keyFor, func(opened OpenedPacket, frames []Frame) error {
		level, space, ok := packetEncryptionLevel(opened.Header.Type)
		if !ok {
			return ErrMalformedPacket
		}
		if opened.Header.Type == PacketInitial {
			if c.peerInitialCID == nil {
				c.peerInitialCID = append([]byte{}, opened.Header.SourceConnectionID...)
				if err := c.addPeerConnectionIDLocked(0, opened.Header.SourceConnectionID, nil); err != nil {
					return err
				}
				c.peerActiveCID, c.hasPeerActiveCID = 0, true
			} else if !bytes.Equal(c.peerInitialCID, opened.Header.SourceConnectionID) {
				return ErrMalformedPacket
			}
		}
		if opened.Header.Type == PacketHandshake {
			c.discardLevelLocked(tls.QUICEncryptionLevelInitial)
		}
		if opened.Header.Type == PacketShortHeader && c.nextReadKey != nil {
			phase := (opened.Header.FirstByte & 0x04) != 0
			if phase != c.readKeyPhase {
				c.prevReadKey = c.readKeys[int(tls.QUICEncryptionLevelApplication)]
				c.readKeys[int(tls.QUICEncryptionLevelApplication)] = c.nextReadKey
				if next, kerr := c.nextReadKey.NextKey(); kerr == nil {
					c.nextReadKey = next
				} else {
					c.nextReadKey = nil
				}
				c.readKeyPhase = phase
				if c.writeKeyPhase != phase {
					if wk := c.writeKeys[int(tls.QUICEncryptionLevelApplication)]; wk != nil {
						if nextW, kerr := wk.NextKey(); kerr == nil {
							c.writeKeys[int(tls.QUICEncryptionLevelApplication)] = nextW
							c.writeKeyPhase = phase
						}
					}
				}
			}
		}
		for _, frame := range frames {
			if !frameAllowedAtLevel(frame.Type, level) {
				return ErrEncryptionLevel
			}
			if err := c.applyFrameLocked(opened, space, level, frame, receivedAt, &events); err != nil {
				return err
			}
			if c.closed != nil {
				break
			}
		}
		return nil
	}, resultBuffer)
	if err != nil {
		if errors.Is(err, ErrAuthenticatedPacket) {
			c.closed = err
			c.streams.Close(err)
		}
		return result, events, err
	}
	if c.closed != nil {
		c.streams.Close(c.closed)
	}
	return result, events, nil
}

func packetEncryptionLevel(packetType PacketType) (tls.QUICEncryptionLevel, PacketNumberSpaceKind, bool) {
	switch packetType {
	case PacketInitial:
		return tls.QUICEncryptionLevelInitial, PacketNumberSpaceInitial, true
	case PacketHandshake:
		return tls.QUICEncryptionLevelHandshake, PacketNumberSpaceHandshake, true
	case PacketZeroRTT:
		return tls.QUICEncryptionLevelEarly, PacketNumberSpaceApplication, true
	case PacketShortHeader:
		return tls.QUICEncryptionLevelApplication, PacketNumberSpaceApplication, true
	default:
		return 0, PacketNumberSpaceInitial, false
	}
}

func frameAllowedAtLevel(frameType uint64, level tls.QUICEncryptionLevel) bool {
	if level == tls.QUICEncryptionLevelInitial || level == tls.QUICEncryptionLevelHandshake {
		switch frameType {
		case uint64(FramePadding), uint64(FramePing), uint64(FrameAck), uint64(FrameAckECN),
			uint64(FrameCrypto), uint64(FrameConnectionClose):
			return true
		default:
			return false
		}
	}
	if level == tls.QUICEncryptionLevelEarly {
		// This implementation disables 0-RTT until replay policy and application
		// admission are in place. The packet key is therefore never installed.
		return false
	}
	if frameType == uint64(FrameCrypto) {
		return false
	}
	return true
}

func (c *ConnectionCore) applyFrameLocked(opened OpenedPacket, space PacketNumberSpaceKind, level tls.QUICEncryptionLevel, frame Frame, receivedAt time.Time, events *[]ConnectionEvent) error {
	switch frame.Type {
	case uint64(FrameCrypto):
		actions, err := c.tls.HandleCrypto(level, frame.Offset, frame.Data)
		if err != nil {
			return err
		}
		return c.applyTLSActionsLocked(actions, events)
	case uint64(FrameStream), uint64(FrameStream) + 1, uint64(FrameStream) + 2, uint64(FrameStream) + 3,
		uint64(FrameStream) + 4, uint64(FrameStream) + 5, uint64(FrameStream) + 6, uint64(FrameStream) + 7:
		stream, err := c.streams.HandleStreamFrame(frame)
		if err != nil {
			return err
		}
		if stream != nil {
			if err := c.ensurePeerBidirectionalSendStreamLocked(frame.StreamID); err != nil {
				return err
			}
			*events = append(*events, ConnectionEvent{Kind: ConnectionStreamData, StreamID: frame.StreamID, Stream: stream})
		}
	case uint64(FrameResetStream):
		stream, err := c.streams.HandleResetStream(frame.StreamID, frame.FinalSize, frame.ErrorCode)
		if err != nil {
			return err
		}
		if stream != nil {
			if err := c.ensurePeerBidirectionalSendStreamLocked(frame.StreamID); err != nil {
				return err
			}
			*events = append(*events, ConnectionEvent{Kind: ConnectionStreamReset, StreamID: frame.StreamID, Stream: stream})
		}
	case uint64(FrameStopSending):
		stream := c.sendStreams[frame.StreamID]
		if stream == nil && frame.StreamID&2 == 0 && frame.StreamID&1 != c.localInitiator {
			receive, err := c.streams.OpenPeerBidirectional(frame.StreamID)
			if err != nil {
				return err
			}
			if receive == nil {
				return nil // A delayed STOP_SENDING for an already retired stream.
			}
			if err := c.ensurePeerBidirectionalSendStreamLocked(frame.StreamID); err != nil {
				return err
			}
			stream = c.sendStreams[frame.StreamID]
		}
		if stream == nil {
			return ErrStreamState
		}
		if err := stream.Abort(frame.ErrorCode); err != nil {
			return err
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameAck), uint64(FrameAckECN):
		appSpace := space == PacketNumberSpaceApplication
		resetPTOBackoff := !(c.tls.isClient && space == PacketNumberSpaceInitial && !c.handshakeConfirmed)
		result, err := c.recovery[space].onAck(frame, receivedAt, appSpace, resetPTOBackoff, c.handshakeConfirmed)
		if err != nil {
			return err
		}
		c.applyRecoveryLocked(space, result)
		*events = append(*events, ConnectionEvent{Kind: ConnectionRecovery, Recovery: result})
	case uint64(FrameMaxData):
		if err := c.sendFlow.SetMaximum(frame.Maximum); err != nil {
			return err
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameMaxStreamData):
		if frame.StreamID&2 != 0 && frame.StreamID&1 != c.localInitiator {
			return ErrStreamState
		}
		if stream := c.sendStreams[frame.StreamID]; stream != nil {
			if err := stream.SetMaxOffset(frame.Maximum); err != nil {
				return err
			}
		} else {
			if frame.StreamID&2 == 0 && frame.StreamID&1 != c.localInitiator {
				receive, err := c.streams.OpenPeerBidirectional(frame.StreamID)
				if err != nil {
					return err
				}
				if receive != nil {
					if err := c.ensurePeerBidirectionalSendStreamLocked(frame.StreamID); err != nil {
						return err
					}
					if send := c.sendStreams[frame.StreamID]; send != nil {
						if err := send.SetMaxOffset(frame.Maximum); err != nil {
							return err
						}
					}
				}
			} else {
				streamNumber := (frame.StreamID >> 2) + 1
				if (frame.StreamID&2 != 0 && streamNumber > c.nextUni) ||
					(frame.StreamID&2 == 0 && frame.StreamID&1 == c.localInitiator && streamNumber > c.nextBidi) {
					return ErrStreamState
				}
				// A valid locally initiated stream with no send state has already
				// retired. Ignore late flow-control credit instead of retaining
				// per-stream state that can grow for the life of the connection.
			}
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameMaxStreamsBidi):
		if frame.Maximum > 1<<60 {
			return ErrMalformedFrame
		}
		if frame.Maximum > c.peerMaxBidi {
			c.peerMaxBidi = frame.Maximum
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameMaxStreamsUni):
		if frame.Maximum > 1<<60 {
			return ErrMalformedFrame
		}
		if frame.Maximum > c.peerMaxUni {
			c.peerMaxUni = frame.Maximum
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameDataBlocked), uint64(FrameStreamDataBlocked), uint64(FrameStreamsBlockedBidi), uint64(FrameStreamsBlockedUni):
		_, _ = c.queueReceiveFlowControlUpdatesLocked()
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameNewConnectionID):
		if c.processor.DestinationCIDLength == 0 {
			return ErrProtocolViolation
		}
		if frame.RetirePriorTo > c.peerRetireTo {
			c.peerRetireTo = frame.RetirePriorTo
			for seq := range c.peerCIDs {
				if seq < frame.RetirePriorTo {
					delete(c.peerCIDs, seq)
					if err := c.queuePeerCIDRetirementLocked(seq); err != nil {
						return err
					}
				}
			}
		}
		if frame.Sequence < c.peerRetireTo {
			if err := c.queuePeerCIDRetirementLocked(frame.Sequence); err != nil {
				return err
			}
		} else {
			cidLength := int(frame.Length)
			if cidLength < 1 || len(frame.Data) != cidLength+16 {
				return ErrMalformedFrame
			}
			if err := c.addPeerConnectionIDLocked(frame.Sequence, frame.Data[:cidLength], frame.Data[cidLength:]); err != nil {
				return err
			}
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameRetireConnectionID):
		event := copiedFrameEvent(frame)
		event.PacketDestinationCID = append([]byte(nil), opened.Header.DestinationConnectionID...)
		*events = append(*events, event)
	case uint64(FrameNewToken):
		if !c.tls.isClient {
			return ErrProtocolViolation
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FramePathChallenge):
		if len(frame.Data) != 8 {
			return ErrMalformedFrame
		}
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameHandshakeDone):
		if !c.tls.isClient {
			return ErrProtocolViolation
		}
		if !c.ready {
			return ErrProtocolViolation
		}
		c.handshakeConfirmed = true
		c.discardLevelLocked(tls.QUICEncryptionLevelHandshake)
		*events = append(*events, copiedFrameEvent(frame))
	case uint64(FrameConnectionClose), uint64(FrameApplicationClose):
		*events = append(*events, copiedFrameEvent(frame))
		if len(frame.Reason) == 0 {
			c.closed = io.EOF
		} else {
			c.closed = errors.New(string(frame.Reason))
		}
		if c.state < ConnectionStateDraining {
			c.state = ConnectionStateDraining
			c.drainDeadline = receivedAt.Add(c.minimumIdleTimeoutLocked())
		}
	default:
		*events = append(*events, copiedFrameEvent(frame))
	}
	_ = opened
	return nil
}

func (c *ConnectionCore) addPeerConnectionIDLocked(sequence uint64, cid, token []byte) error {
	if sequence > MaxVarint || len(cid) > MaxConnectionIDLength || len(token) != 0 && len(token) != 16 || len(cid) == 0 && sequence != 0 {
		return ErrMalformedFrame
	}
	if existing, ok := c.peerCIDs[sequence]; ok {
		if !bytes.Equal(existing.id, cid) {
			return ErrProtocolViolation
		}
		if len(token) != 0 {
			if existing.hasToken && !bytes.Equal(existing.token[:], token) {
				return ErrProtocolViolation
			}
			copy(existing.token[:], token)
			existing.hasToken = true
			c.peerCIDs[sequence] = existing
		}
		return nil
	}
	for _, existing := range c.peerCIDs {
		if bytes.Equal(existing.id, cid) {
			return ErrProtocolViolation
		}
	}
	if uint64(len(c.peerCIDs)) >= c.localCIDLimit {
		return ErrConnectionIDLimit
	}
	entry := peerConnectionID{id: append([]byte(nil), cid...)}
	if len(token) != 0 {
		copy(entry.token[:], token)
		entry.hasToken = true
	}
	c.peerCIDs[sequence] = entry
	return nil
}

func (c *ConnectionCore) queuePeerCIDRetirementLocked(sequence uint64) error {
	wire, err := AppendFrameVarints(nil, uint64(FrameRetireConnectionID), sequence)
	if err != nil {
		return err
	}
	_, err = c.appQueue.Enqueue(wire)
	return err
}

// RotatePeerConnectionID selects the lowest-sequence unused peer connection
// ID received so far and queues RETIRE_CONNECTION_ID for the previously active
// ID. The caller must update its packet scheduler to the returned ID before
// allowing another packet to be prepared. A false changed result means no
// replacement is currently available.
func (c *ConnectionCore) RotatePeerConnectionID() (sequence uint64, cid []byte, changed bool, err error) {
	if c == nil {
		return 0, nil, false, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return 0, nil, false, c.closed
	}
	var next uint64
	var found bool
	for candidate := range c.peerCIDs {
		if candidate < c.peerRetireTo || c.hasPeerActiveCID && candidate == c.peerActiveCID {
			continue
		}
		if !found || candidate < next {
			next, found = candidate, true
		}
	}
	if !found {
		return 0, nil, false, nil
	}
	if c.hasPeerActiveCID {
		if _, stillActive := c.peerCIDs[c.peerActiveCID]; stillActive {
			if err := c.queuePeerCIDRetirementLocked(c.peerActiveCID); err != nil {
				return 0, nil, false, err
			}
			delete(c.peerCIDs, c.peerActiveCID)
		}
	}
	entry := c.peerCIDs[next]
	c.peerActiveCID, c.hasPeerActiveCID = next, true
	return next, append([]byte(nil), entry.id...), true, nil
}

// AvailablePeerConnectionID returns the lowest-sequence peer connection ID
// that can replace the active ID. It does not retire the current ID, allowing
// path validation to complete before the old path's CID is discarded.
func (c *ConnectionCore) AvailablePeerConnectionID() (sequence uint64, cid []byte, ok bool, err error) {
	if c == nil {
		return 0, nil, false, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return 0, nil, false, c.closed
	}
	var next uint64
	found := false
	for candidate := range c.peerCIDs {
		if candidate < c.peerRetireTo || c.hasPeerActiveCID && candidate == c.peerActiveCID {
			continue
		}
		if !found || candidate < next {
			next, found = candidate, true
		}
	}
	if !found {
		return 0, nil, false, nil
	}
	return next, append([]byte(nil), c.peerCIDs[next].id...), true, nil
}

// ActivatePeerConnectionID makes a previously selected peer CID active and
// queues retirement of the old CID. Callers that validate a new path should
// wait until validation succeeds before invoking this method.
func (c *ConnectionCore) ActivatePeerConnectionID(sequence uint64) error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	_, ok := c.peerCIDs[sequence]
	if !ok || sequence < c.peerRetireTo {
		return ErrConnectionState
	}
	if c.hasPeerActiveCID && sequence == c.peerActiveCID {
		return nil
	}
	if c.hasPeerActiveCID {
		if _, stillActive := c.peerCIDs[c.peerActiveCID]; stillActive {
			if err := c.queuePeerCIDRetirementLocked(c.peerActiveCID); err != nil {
				return err
			}
			delete(c.peerCIDs, c.peerActiveCID)
		}
	}
	c.peerActiveCID, c.hasPeerActiveCID = sequence, true
	return nil
}

// ensurePeerBidirectionalSendStreamLocked creates the local send half when a
// peer-initiated bidirectional stream is first observed. RESET_STREAM can be
// that first frame just as STREAM can; the HTTP/3 layer still needs both halves
// to process the resulting stream event correctly.
func (c *ConnectionCore) ensurePeerBidirectionalSendStreamLocked(streamID uint64) error {
	if streamID&2 != 0 || streamID&1 == c.localInitiator {
		return nil
	}
	if _, exists := c.sendStreams[streamID]; exists {
		return nil
	}
	_, err := c.newSendStreamLocked(streamID, 0)
	return err
}

// ResetRecoveryForPath abandons recovery measurements from the previous
// network path and makes outstanding reliable application data eligible for
// retransmission. It is called only after a path change has been initiated or
// validated by the endpoint.
func (c *ConnectionCore) ResetRecoveryForPath() error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || !c.ready {
		return ErrConnectionState
	}
	c.appQueue.RequeueAll()
	c.cryptoQueues[int(tls.QUICEncryptionLevelApplication)].RequeueAll()
	c.recovery[PacketNumberSpaceApplication].ResetPathState(DefaultMaxDatagramSize)
	return nil
}

func (c *ConnectionCore) applyRecoveryLocked(space PacketNumberSpaceKind, result RecoveryResult) {
	if len(result.Acknowledged) != 0 {
		for _, recovery := range c.recovery {
			recovery.ResetPTO()
		}
	}
	switch space {
	case PacketNumberSpaceInitial:
		c.cryptoQueues[int(tls.QUICEncryptionLevelInitial)].ApplyRecovery(result)
	case PacketNumberSpaceHandshake:
		c.cryptoQueues[int(tls.QUICEncryptionLevelHandshake)].ApplyRecovery(result)
	case PacketNumberSpaceApplication:
		c.appQueue.ApplyRecovery(result)
		c.cryptoQueues[int(tls.QUICEncryptionLevelApplication)].ApplyRecovery(result)
	}
}

func (c *ConnectionCore) nextLossDetectionTimeoutLocked() (time.Time, LossDetectionTimeout, bool) {
	var earliestLoss, earliestPTO time.Time
	var lossSpace, ptoSpace PacketNumberSpaceKind
	hasLoss, hasPTO := false, false
	for space := PacketNumberSpaceInitial; space <= PacketNumberSpaceApplication; space++ {
		if space == PacketNumberSpaceApplication && !c.ready {
			continue
		}
		deadline, kind, ok := c.recovery[space].NextTimeout(space == PacketNumberSpaceApplication)
		if !ok {
			continue
		}
		if space == PacketNumberSpaceApplication && kind == RecoveryTimeoutPTO && !c.handshakeConfirmed {
			continue
		}
		if kind == RecoveryTimeoutLoss {
			if !hasLoss || deadline.Before(earliestLoss) {
				earliestLoss, lossSpace, hasLoss = deadline, space, true
			}
		} else if kind == RecoveryTimeoutPTO && (!hasPTO || deadline.Before(earliestPTO)) {
			earliestPTO, ptoSpace, hasPTO = deadline, space, true
		}
	}
	if hasLoss {
		return earliestLoss, LossDetectionTimeout{Space: lossSpace, Kind: RecoveryTimeoutLoss}, true
	}
	if hasPTO {
		return earliestPTO, LossDetectionTimeout{Space: ptoSpace, Kind: RecoveryTimeoutPTO}, true
	}
	return time.Time{}, LossDetectionTimeout{}, false
}

// NextLossDetectionTimeout returns the earliest loss-time or PTO deadline
// across packet-number spaces. The owner should arm one connection timer.
func (c *ConnectionCore) NextLossDetectionTimeout() (time.Time, LossDetectionTimeout, bool) {
	if c == nil {
		return time.Time{}, LossDetectionTimeout{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return time.Time{}, LossDetectionTimeout{}, false
	}
	return c.nextLossDetectionTimeoutLocked()
}

// HandleLossDetectionTimeout processes a due loss-time or PTO event. On loss,
// retransmittable frames are returned to their queue. On PTO, kind identifies
// the space in which the caller must schedule an ack-eliciting probe.
func (c *ConnectionCore) HandleLossDetectionTimeout(now time.Time) (LossDetectionTimeout, RecoveryResult, bool, error) {
	var empty RecoveryResult
	if c == nil {
		return LossDetectionTimeout{}, empty, false, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return LossDetectionTimeout{}, empty, false, c.closed
	}
	deadline, timeout, ok := c.nextLossDetectionTimeoutLocked()
	if !ok || deadline.After(now) {
		return LossDetectionTimeout{}, empty, false, nil
	}
	result, kind, fired := c.recovery[timeout.Space].OnTimeout(now, timeout.Space == PacketNumberSpaceApplication)
	if !fired {
		return LossDetectionTimeout{}, empty, false, nil
	}
	timeout.Kind = kind
	if kind == RecoveryTimeoutLoss {
		c.applyRecoveryLocked(timeout.Space, result)
	}
	return timeout, result, true, nil
}

// QueueProbe arranges an ack-eliciting transmission in the specified packet
// number space. It reuses an in-flight reliable frame when possible and falls
// back to PING when no data frame is available.
func (c *ConnectionCore) QueueProbe(space PacketNumberSpaceKind) error {
	if c == nil || space > PacketNumberSpaceApplication {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	var queues []*ReliableFrameQueue
	switch space {
	case PacketNumberSpaceInitial:
		queues = []*ReliableFrameQueue{c.cryptoQueues[int(tls.QUICEncryptionLevelInitial)]}
	case PacketNumberSpaceHandshake:
		queues = []*ReliableFrameQueue{c.cryptoQueues[int(tls.QUICEncryptionLevelHandshake)]}
	case PacketNumberSpaceApplication:
		if !c.ready {
			return ErrConnectionState
		}
		queues = []*ReliableFrameQueue{c.cryptoQueues[int(tls.QUICEncryptionLevelApplication)], c.appQueue}
	}
	for _, queue := range queues {
		if queue.RequeueProbeBatch(1100) {
			return nil
		}
	}
	ping, err := AppendVarint(nil, uint64(FramePing))
	if err != nil {
		return err
	}
	_, err = queues[0].Enqueue(ping)
	return err
}

func copiedFrameEvent(frame Frame) ConnectionEvent {
	frame.Data = append([]byte(nil), frame.Data...)
	frame.Reason = append([]byte(nil), frame.Reason...)
	frame.Ranges = append([]AckRange(nil), frame.Ranges...)
	return ConnectionEvent{Kind: ConnectionFrameReceived, Frame: frame}
}

func (c *ConnectionCore) applyTLSActionsLocked(actions []TLSAction, events *[]ConnectionEvent) error {
	for _, action := range actions {
		idx := int(action.Level)
		if idx < 0 || idx >= len(c.readKeys) {
			return ErrEncryptionLevel
		}
		switch action.Kind {
		case TLSReadKey:
			if action.Level != tls.QUICEncryptionLevelEarly {
				c.readKeys[idx] = action.Key
				if action.Level == tls.QUICEncryptionLevelApplication && action.Key != nil {
					if next, err := action.Key.NextKey(); err == nil {
						c.nextReadKey = next
					}
				}
			}
		case TLSWriteKey:
			c.writeKeys[idx] = action.Key
		case TLSWriteCrypto:
			const maxCryptoChunk = 1000
			data := action.Data
			offset := action.Offset
			if len(data) == 0 {
				wire, err := AppendCryptoFrame(nil, offset, nil)
				if err != nil {
					return err
				}
				if _, err := c.cryptoQueues[idx].Enqueue(wire); err != nil {
					return err
				}
				break
			}
			for len(data) > 0 {
				n := len(data)
				if n > maxCryptoChunk {
					n = maxCryptoChunk
				}
				wire, err := AppendCryptoFrame(nil, offset, data[:n])
				if err != nil {
					return err
				}
				if _, err := c.cryptoQueues[idx].Enqueue(wire); err != nil {
					return err
				}
				offset += uint64(n)
				data = data[n:]
			}
		case TLSPeerTransportParameters:
			parameters, err := ParseTransportParameters(action.PeerParameters)
			if err != nil {
				return err
			}
			if c.tls.isClient {
				if err := parameters.ValidateServer(c.clientOriginalDCID, c.clientRetrySourceCID, c.peerInitialCID); err != nil {
					return err
				}
			} else if err := parameters.ValidateClient(c.peerInitialCID); err != nil {
				return err
			}
			if err := c.sendFlow.SetMaximum(parameters.InitialMaxData); err != nil {
				return err
			}
			copyParameters := parameters
			c.peerParameters = &copyParameters
			if c.tls.isClient {
				if parameters.StatelessResetToken != nil && c.peerInitialCID != nil {
					if err := c.addPeerConnectionIDLocked(0, c.peerInitialCID, parameters.StatelessResetToken); err != nil {
						return err
					}
				}
				if parameters.PreferredAddress != nil {
					value := parameters.PreferredAddress
					cidLength := int(value[24])
					cidStart := 25
					if err := c.addPeerConnectionIDLocked(1, value[cidStart:cidStart+cidLength], value[cidStart+cidLength:]); err != nil {
						return err
					}
				}
			}
			c.peerMaxBidi, c.peerMaxUni = parameters.InitialMaxStreamsBidi, parameters.InitialMaxStreamsUni
			for _, recovery := range c.recovery {
				if err := recovery.SetPeerAckParameters(uint8(parameters.AckDelayExponent), time.Duration(parameters.MaxAckDelay)*time.Millisecond); err != nil {
					return err
				}
			}
		case TLSHandshakeComplete:
			c.ready = true
			if c.state == ConnectionStateHandshake {
				c.state = ConnectionStateEstablished
			}
			c.discardLevelLocked(tls.QUICEncryptionLevelInitial)
			if !c.tls.isClient {
				c.handshakeConfirmed = true
				c.discardLevelLocked(tls.QUICEncryptionLevelHandshake)
			}
			if !c.tls.isClient {
				handshakeDone, err := AppendVarint(nil, uint64(FrameHandshakeDone))
				if err != nil {
					return err
				}
				if _, err := c.appQueue.Enqueue(handshakeDone); err != nil {
					return err
				}
			}
			*events = append(*events, ConnectionEvent{Kind: ConnectionReady, State: action.State})
		}
		*events = append(*events, ConnectionEvent{Kind: ConnectionTLSAction, Level: action.Level, TLS: action})
	}
	return nil
}

func (c *ConnectionCore) newSendStreamLocked(streamID uint64, maxFramePayload int) (*SendStream, error) {
	if c.peerParameters == nil || streamID > MaxVarint || streamID&2 != 0 && streamID&1 != c.localInitiator {
		return nil, ErrConnectionState
	}
	limit := c.peerParameters.InitialMaxStreamDataUni
	if streamID&2 == 0 {
		if streamID&1 == c.localInitiator {
			limit = c.peerParameters.InitialMaxStreamDataBidiRemote
		} else {
			limit = c.peerParameters.InitialMaxStreamDataBidiLocal
		}
	}
	stream, err := NewSendStream(streamID, limit, maxFramePayload, c.sendFlow, c.appQueue)
	if err != nil {
		return nil, err
	}
	c.sendStreams[streamID] = stream
	return stream, nil
}

// RegisterSendStream adds an application send half for a stream. A peer
// initiated bidirectional stream is normally registered automatically when
// its first STREAM frame arrives.
func (c *ConnectionCore) RegisterSendStream(streamID uint64, maxFramePayload int) (*SendStream, error) {
	if c == nil {
		return nil, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || c.peerParameters == nil || c.sendStreams[streamID] != nil {
		return nil, ErrConnectionState
	}
	if streamID > MaxVarint {
		return nil, ErrStreamState
	}
	if streamID&1 != c.localInitiator && streamID&2 != 0 {
		// A peer-initiated unidirectional stream has no send half at this
		// endpoint. Only locally initiated unidirectional streams are writable.
		return nil, ErrStreamState
	}
	if streamID&1 == c.localInitiator {
		count := (streamID >> 2) + 1
		if streamID&2 != 0 {
			if count > c.peerMaxUni {
				return nil, ErrStreamLimit
			}
			if count > c.nextUni {
				c.nextUni = count
			}
		} else {
			if count > c.peerMaxBidi {
				return nil, ErrStreamLimit
			}
			if _, exists := c.streams.Stream(streamID); !exists {
				return nil, ErrStreamState
			}
			if count > c.nextBidi {
				c.nextBidi = count
			}
		}
	} else if streamID&2 == 0 {
		if _, exists := c.streams.Stream(streamID); !exists {
			return nil, ErrStreamState
		}
	}
	return c.newSendStreamLocked(streamID, maxFramePayload)
}

// OpenBidirectionalStream allocates the next locally initiated bidirectional
// stream and registers both its send and receive halves.
func (c *ConnectionCore) OpenBidirectionalStream(maxFramePayload int) (uint64, *RecvStream, *SendStream, error) {
	if c == nil {
		return 0, nil, nil, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || c.peerParameters == nil || c.nextBidi >= c.peerMaxBidi || c.nextBidi >= 1<<60 {
		return 0, nil, nil, ErrStreamLimit
	}
	streamID := c.nextBidi<<2 | c.localInitiator
	send, err := c.newSendStreamLocked(streamID, maxFramePayload)
	if err != nil {
		return 0, nil, nil, err
	}
	recv, err := c.streams.RegisterLocalBidirectional(streamID)
	if err != nil {
		delete(c.sendStreams, streamID)
		return 0, nil, nil, err
	}
	c.nextBidi++
	return streamID, recv, send, nil
}

// OpenUnidirectionalStream allocates a locally initiated send-only stream.
func (c *ConnectionCore) OpenUnidirectionalStream(maxFramePayload int) (uint64, *SendStream, error) {
	if c == nil {
		return 0, nil, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || c.peerParameters == nil || c.nextUni >= c.peerMaxUni || c.nextUni >= 1<<60 {
		return 0, nil, ErrStreamLimit
	}
	streamID := c.nextUni<<2 | c.localInitiator | 2
	send, err := c.newSendStreamLocked(streamID, maxFramePayload)
	if err != nil {
		return 0, nil, err
	}
	c.nextUni++
	return streamID, send, nil
}

func (c *ConnectionCore) SendStream(streamID uint64) (*SendStream, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	stream, ok := c.sendStreams[streamID]
	c.mu.Unlock()
	return stream, ok
}

func (c *ConnectionCore) ReadKey(level tls.QUICEncryptionLevel) *PacketKey {
	if c == nil || int(level) >= len(c.readKeys) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readKeys[int(level)]
}

func (c *ConnectionCore) WriteKey(level tls.QUICEncryptionLevel) *PacketKey {
	if c == nil || int(level) >= len(c.writeKeys) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeKeys[int(level)]
}

func (c *ConnectionCore) SendFlowController() *SendFlowController {
	if c == nil {
		return nil
	}
	return c.sendFlow
}

func (c *ConnectionCore) ApplicationQueue() *ReliableFrameQueue {
	if c == nil {
		return nil
	}
	return c.appQueue
}

func (c *ConnectionCore) PendingCrypto(level tls.QUICEncryptionLevel, maxBytes int) ([]OutboundFrame, int, error) {
	if c == nil || level != tls.QUICEncryptionLevelInitial && level != tls.QUICEncryptionLevelHandshake && level != tls.QUICEncryptionLevelApplication {
		return nil, 0, ErrEncryptionLevel
	}
	return c.cryptoQueues[int(level)].Pending(maxBytes)
}

func (c *ConnectionCore) PendingApplication(maxBytes int) ([]OutboundFrame, int, error) {
	if c == nil {
		return nil, 0, ErrConnectionState
	}
	return c.appQueue.Pending(maxBytes)
}

// QueueReceiveFlowControlUpdates moves newly granted receive credit into the
// reliable application queue as MAX_DATA, MAX_STREAM_DATA, and MAX_STREAMS frames.
func (c *ConnectionCore) QueueReceiveFlowControlUpdates() (int, error) {
	if c == nil {
		return 0, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return 0, c.closed
	}
	return c.queueReceiveFlowControlUpdatesLocked()
}

func (c *ConnectionCore) queueReceiveFlowControlUpdatesLocked() (int, error) {
	updates := c.streams.DrainFlowControlUpdates()
	if len(updates) == 0 {
		return 0, nil
	}
	wires := make([][]byte, 0, len(updates))
	for _, update := range updates {
		var (
			wire []byte
			err  error
		)
		switch update.Type {
		case uint64(FrameMaxData):
			wire, err = AppendFrameVarints(nil, uint64(FrameMaxData), update.Maximum)
		case uint64(FrameMaxStreamData):
			wire, err = AppendFrameVarints(nil, uint64(FrameMaxStreamData), update.StreamID, update.Maximum)
		case uint64(FrameMaxStreamsBidi):
			wire, err = AppendFrameVarints(nil, uint64(FrameMaxStreamsBidi), update.Maximum)
		case uint64(FrameMaxStreamsUni):
			wire, err = AppendFrameVarints(nil, uint64(FrameMaxStreamsUni), update.Maximum)
		default:
			err = ErrMalformedFrame
		}
		if err != nil {
			c.streams.restoreFlowControlUpdates(updates)
			return 0, err
		}
		wires = append(wires, wire)
	}
	ids, err := c.appQueue.EnqueueBatch(wires)
	if err != nil {
		c.streams.restoreFlowControlUpdates(updates)
		return 0, err
	}
	return len(ids), nil
}

// StopReceivingStream queues STOP_SENDING and releases the receive stream's
// buffered memory. In-flight peer data is still accounted against MAX_DATA.
func (c *ConnectionCore) StopReceivingStream(streamID, errorCode uint64) error {
	if c == nil || streamID > MaxVarint || errorCode > MaxVarint {
		return ErrMalformedFrame
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	stream, ok := c.streams.Stream(streamID)
	if !ok {
		return ErrStreamState
	}
	if stream.FinalSizeKnown() || stream.Stopped() {
		return nil
	}
	wire, err := AppendFrameVarints(nil, uint64(FrameStopSending), streamID, errorCode)
	if err != nil {
		return err
	}
	if _, err := c.appQueue.Enqueue(wire); err != nil {
		return err
	}
	return c.streams.StopReading(streamID, io.ErrClosedPipe)
}

func (c *ConnectionCore) RecordPacketSent(space PacketNumberSpaceKind, packet SentPacket) error {
	if c == nil || space > PacketNumberSpaceApplication {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	return c.recovery[space].OnPacketSent(packet)
}

func (c *ConnectionCore) RecordApplicationPacketSent(packet SentPacket, frameIDs []uint64) error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	return c.appQueue.PacketSent(c.recovery[PacketNumberSpaceApplication], packet, frameIDs)
}

func (c *ConnectionCore) RecordCryptoPacketSent(level tls.QUICEncryptionLevel, packet SentPacket, frameIDs []uint64) error {
	if c == nil || int(level) >= len(c.cryptoQueues) || level == tls.QUICEncryptionLevelEarly {
		return ErrEncryptionLevel
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	space := PacketNumberSpaceInitial
	switch level {
	case tls.QUICEncryptionLevelHandshake:
		space = PacketNumberSpaceHandshake
	case tls.QUICEncryptionLevelApplication:
		space = PacketNumberSpaceApplication
	}
	return c.cryptoQueues[int(level)].PacketSent(c.recovery[space], packet, frameIDs)
}

func (c *ConnectionCore) ReservePacketNumber(space PacketNumberSpaceKind) (uint64, error) {
	if c == nil || space > PacketNumberSpaceApplication {
		return 0, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return 0, c.closed
	}
	return c.packetNumbers.Reserve(space)
}

// ReleasePacketNumbers rolls back reservations only for packets that are known
// not to have been transmitted. The operation is atomic across packet-number
// spaces so coalesced packet preparation cannot leave a partial rollback.
func (c *ConnectionCore) ReleasePacketNumbers(reservations []PacketNumberReservation) error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return c.closed
	}
	allocator := c.packetNumbers
	for _, reservation := range reservations {
		if err := allocator.Release(reservation.Space, reservation.Number); err != nil {
			return err
		}
	}
	c.packetNumbers = allocator
	return nil
}

func (c *ConnectionCore) AckRanges(space PacketNumberSpaceKind) []AckRange {
	if c == nil || space > PacketNumberSpaceApplication {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.processor.PacketNumberSpace(space).AckRanges()
}

func (c *ConnectionCore) ShouldAck(space PacketNumberSpaceKind) bool {
	if c == nil || space > PacketNumberSpaceApplication {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.processor.PacketNumberSpace(space).ShouldAck()
}

func (c *ConnectionCore) AppendAck(space PacketNumberSpaceKind, dst []byte, now time.Time, exponent uint8) ([]byte, error) {
	if c == nil || space > PacketNumberSpaceApplication {
		return dst, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.processor.PacketNumberSpace(space).AppendAck(dst, now, exponent, nil)
}

// AckSnapshot encodes the current pending ACK state and returns its generation
// so a concurrent receive cannot be accidentally cleared after this snapshot
// is written to the network.
func (c *ConnectionCore) AckSnapshot(space PacketNumberSpaceKind, now time.Time, exponent uint8) ([]byte, uint64, bool, error) {
	if c == nil || space > PacketNumberSpaceApplication {
		return nil, 0, false, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	packetSpace := c.processor.PacketNumberSpace(space)
	if !packetSpace.ShouldAck() {
		return nil, packetSpace.AckGeneration(), false, nil
	}
	wire, err := packetSpace.AppendAck(nil, now, exponent, packetSpace.ECN())
	if err != nil {
		return nil, 0, false, err
	}
	return wire, packetSpace.AckGeneration(), true, nil
}

// ResetPathRecovery resets RTT, cwnd, and PTO state after migrating to a new
// network path (RFC 9000 §9.4).
func (c *ConnectionCore) ResetPathRecovery() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.recovery[PacketNumberSpaceApplication].ResetPath()
	c.mu.Unlock()
}

// RecordECN records a received IP ECN codepoint (ECT(0)=2, ECT(1)=1, CE=3)
// for the given packet-number space so subsequent ACKs emit ACK_ECN frames.
func (c *ConnectionCore) RecordECN(space PacketNumberSpaceKind, codepoint uint8) {
	if c == nil || space > PacketNumberSpaceApplication || codepoint&0x03 == 0 {
		return
	}
	c.mu.Lock()
	c.processor.PacketNumberSpace(space).RecordECN(codepoint)
	c.mu.Unlock()
}

// ECNMarkingEnabled reports whether the application packet-number space still
// accepts ECN feedback and may send ECT-marked packets.
func (c *ConnectionCore) ECNMarkingEnabled() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, recovery := range c.recovery {
		if !recovery.ECNMarkingEnabled() {
			return false
		}
	}
	return true
}

func (c *ConnectionCore) AckSent(space PacketNumberSpaceKind) {
	if c == nil || space > PacketNumberSpaceApplication {
		return
	}
	c.mu.Lock()
	c.processor.PacketNumberSpace(space).AckSent()
	c.mu.Unlock()
}

func (c *ConnectionCore) AckSentIfGeneration(space PacketNumberSpaceKind, generation uint64) bool {
	if c == nil || space > PacketNumberSpaceApplication {
		return false
	}
	c.mu.Lock()
	consumed := c.processor.PacketNumberSpace(space).AckSentIfGeneration(generation)
	c.mu.Unlock()
	return consumed
}

// LargestAcknowledged returns the largest peer-acknowledged packet number in
// a packet-number space for safe packet-number truncation.
func (c *ConnectionCore) LargestAcknowledged(space PacketNumberSpaceKind) (uint64, bool) {
	if c == nil || space > PacketNumberSpaceApplication {
		return 0, false
	}
	c.mu.Lock()
	number, ok := c.recovery[space].LargestAcked()
	c.mu.Unlock()
	return number, ok
}

// CanSend reports whether an ack-eliciting packet of bytes fits the current
// congestion window in the selected packet-number space.
func (c *ConnectionCore) CanSend(space PacketNumberSpaceKind, bytes int) bool {
	if c == nil || space > PacketNumberSpaceApplication {
		return false
	}
	c.mu.Lock()
	ok := c.recovery[space].CanSend(bytes)
	c.mu.Unlock()
	return ok
}

// PacingDelay reports how long an ack-eliciting packet must wait before the
// next path-paced send is permitted.
func (c *ConnectionCore) PacingDelay(now time.Time) time.Duration {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	delay := c.recovery[PacketNumberSpaceApplication].PacingDelay(1, now)
	c.mu.Unlock()
	return delay
}

// OnPacedSend advances the shared path pacing schedule after a successful
// ack-eliciting UDP datagram write.
func (c *ConnectionCore) OnPacedSend(bytes int, sentAt time.Time) {
	if c == nil || bytes <= 0 {
		return
	}
	c.mu.Lock()
	c.recovery[PacketNumberSpaceApplication].OnPacedSend(bytes, sentAt)
	c.mu.Unlock()
}

func (c *ConnectionCore) Ready() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ready
}

// HandshakeConfirmed reports whether this endpoint has confirmed the QUIC
// handshake. Servers confirm when TLS completes; clients confirm on
// HANDSHAKE_DONE.
func (c *ConnectionCore) HandshakeConfirmed() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handshakeConfirmed
}

// ConnectionStats exposes live recovery and lifecycle metrics for one QUIC
// connection.
type ConnectionStats struct {
	State          ConnectionLifecycleState
	Ready          bool
	SmoothedRTT    time.Duration
	MinRTT         time.Duration
	CongestionWnd  int64
	BytesInFlight  int64
	PTOCount       uint32
	TrackedStreams int
}

// Stats returns a point-in-time snapshot of connection recovery and stream state.
func (c *ConnectionCore) Stats() ConnectionStats {
	if c == nil {
		return ConnectionStats{State: ConnectionStateClosed}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	app := c.recovery[PacketNumberSpaceApplication]
	return ConnectionStats{
		State:          c.state,
		Ready:          c.ready,
		SmoothedRTT:    app.state.smoothedRTT,
		MinRTT:         app.state.minRTT,
		CongestionWnd:  app.state.cwnd,
		BytesInFlight:  app.state.bytesInFlight,
		PTOCount:       app.state.ptoCount,
		TrackedStreams: c.streams.TrackedCount(),
	}
}

// CloseError reports the terminal connection error, if any.
func (c *ConnectionCore) CloseError() error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// PeerTransportParameters returns a snapshot of the parameters received from
// TLS, once the peer has supplied them.
func (c *ConnectionCore) PeerTransportParameters() (TransportParameters, bool) {
	if c == nil {
		return TransportParameters{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peerParameters == nil {
		return TransportParameters{}, false
	}
	parameters := *c.peerParameters
	parameters.OriginalDestinationConnectionID = append([]byte(nil), parameters.OriginalDestinationConnectionID...)
	parameters.StatelessResetToken = append([]byte(nil), parameters.StatelessResetToken...)
	parameters.PreferredAddress = append([]byte(nil), parameters.PreferredAddress...)
	parameters.InitialSourceConnectionID = append([]byte(nil), parameters.InitialSourceConnectionID...)
	parameters.RetrySourceConnectionID = append([]byte(nil), parameters.RetrySourceConnectionID...)
	if parameters.Other != nil {
		other := make(map[uint64][]byte, len(parameters.Other))
		for id, value := range parameters.Other {
			other[id] = append([]byte(nil), value...)
		}
		parameters.Other = other
	}
	return parameters, true
}

// PeerMaxUDPPayloadSize reports the maximum UDP payload the peer is willing to
// receive. Before transport parameters arrive, QUIC's default applies.
func (c *ConnectionCore) PeerMaxUDPPayloadSize() (uint64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peerParameters == nil {
		return 0, false
	}
	return c.peerParameters.MaxUDPPayloadSize, true
}

// MinimumIdleTimeout returns three times the current application PTO, which
// is the QUIC minimum idle period before permitting local expiry.
func (c *ConnectionCore) MinimumIdleTimeout() time.Duration {
	if c == nil {
		return 3 * DefaultInitialRTT
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.minimumIdleTimeoutLocked()
}

// ProbeTimeout returns the current application PTO for path-validation retry
// pacing. It remains bounded below by the transport's initial RTT estimate.
func (c *ConnectionCore) ProbeTimeout() time.Duration {
	if c == nil {
		return DefaultInitialRTT * 3
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	pto := c.recovery[PacketNumberSpaceApplication].PTO(true)
	if pto < DefaultInitialRTT {
		return DefaultInitialRTT
	}
	return pto
}

func (c *ConnectionCore) minimumIdleTimeoutLocked() time.Duration {
	pto := c.recovery[PacketNumberSpaceApplication].PTO(true)
	if pto > time.Duration(1<<63-1)/3 {
		return time.Duration(1<<63 - 1)
	}
	return 3 * pto
}

func (c *ConnectionCore) discardLevelLocked(level tls.QUICEncryptionLevel) {
	idx := int(level)
	if idx < 0 || idx >= len(c.readKeys) {
		return
	}
	c.readKeys[idx] = nil
	c.writeKeys[idx] = nil
	if c.cryptoQueues[idx] != nil {
		c.cryptoQueues[idx].Reset()
	}
	switch level {
	case tls.QUICEncryptionLevelInitial:
		c.recovery[PacketNumberSpaceInitial].DiscardPackets()
	case tls.QUICEncryptionLevelHandshake:
		c.recovery[PacketNumberSpaceHandshake].DiscardPackets()
	}
}

// RetireStream releases tracking state for a completed stream and queues any
// resulting MAX_STREAMS credit update.
func (c *ConnectionCore) RetireStream(streamID uint64) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return false
	}
	retired := c.streams.RetireStream(streamID)
	if retired {
		if send, ok := c.sendStreams[streamID]; ok && send.Closed() {
			delete(c.sendStreams, streamID)
		}
		_, _ = c.queueReceiveFlowControlUpdatesLocked()
	}
	return retired
}

// UpdateKeys initiates a 1-RTT key update per RFC 9001 §6.
func (c *ConnectionCore) UpdateKeys() error {
	if c == nil {
		return ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil || !c.ready {
		return ErrConnectionState
	}
	wk := c.writeKeys[int(tls.QUICEncryptionLevelApplication)]
	if wk == nil {
		return ErrPacketProtection
	}
	nextWrite, err := wk.NextKey()
	if err != nil {
		return err
	}
	c.writeKeys[int(tls.QUICEncryptionLevelApplication)] = nextWrite
	c.writeKeyPhase = !c.writeKeyPhase
	return nil
}

// WriteKeyPhase returns the current 1-RTT Key Phase bit.
func (c *ConnectionCore) WriteKeyPhase() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeKeyPhase
}

// State returns the current QUIC connection lifecycle state.
func (c *ConnectionCore) State() ConnectionLifecycleState {
	if c == nil {
		return ConnectionStateClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// CloseWithError transitions the connection into Closing, records a serialized
// CONNECTION_CLOSE frame for transmission/retransmission during the drain
// period, and returns that frame.
func (c *ConnectionCore) CloseWithError(application bool, code, frameType uint64, reason string, now time.Time) ([]byte, error) {
	if c == nil {
		return nil, ErrConnectionState
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state >= ConnectionStateClosing {
		return append([]byte(nil), c.closeFrame...), nil
	}
	frame, err := AppendConnectionClose(nil, application, code, frameType, []byte(reason))
	if err != nil {
		return nil, err
	}
	if reason != "" {
		c.closed = errors.New(reason)
	} else {
		c.closed = io.EOF
	}
	c.state = ConnectionStateClosing
	c.closeFrame = frame
	c.drainDeadline = now.Add(c.minimumIdleTimeoutLocked())
	c.streams.Close(c.closed)
	return append([]byte(nil), frame...), nil
}

// CheckStatelessReset inspects a short-header datagram that failed packet
// protection against the peer's transport-parameter stateless reset token and
// all active NEW_CONNECTION_ID reset tokens. On match it transitions the
// connection into Draining with ErrStatelessReset.
func (c *ConnectionCore) CheckStatelessReset(datagram []byte) bool {
	if c == nil || len(datagram) < 21 || datagram[0]&0x80 != 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed != nil {
		return errors.Is(c.closed, ErrStatelessReset)
	}
	matched := false
	if c.peerParameters != nil && len(c.peerParameters.StatelessResetToken) == 16 {
		if IsStatelessReset(datagram, c.peerParameters.StatelessResetToken) {
			matched = true
		}
	}
	if !matched {
		for _, pcid := range c.peerCIDs {
			if pcid.hasToken && IsStatelessReset(datagram, pcid.token[:]) {
				matched = true
				break
			}
		}
	}
	if !matched {
		return false
	}
	c.closed = ErrStatelessReset
	c.state = ConnectionStateDraining
	c.drainDeadline = time.Now().Add(c.minimumIdleTimeoutLocked())
	c.streams.Close(ErrStatelessReset)
	return true
}

// DrainExpired reports whether the closing/draining period has elapsed.
func (c *ConnectionCore) DrainExpired(now time.Time) bool {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == ConnectionStateClosed {
		return true
	}
	if (c.state == ConnectionStateClosing || c.state == ConnectionStateDraining) && !c.drainDeadline.IsZero() && !now.Before(c.drainDeadline) {
		c.state = ConnectionStateClosed
		return true
	}
	return false
}

func (c *ConnectionCore) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed == nil {
		c.closed = io.EOF
	}
	c.state = ConnectionStateClosed
	closeErr := c.closed
	c.mu.Unlock()
	c.streams.Close(closeErr)
	return c.tls.Close()
}

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
