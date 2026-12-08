package quic

import (
	"errors"
	"sync"
	"time"

	"crypto/tls"
)

var ErrPacketSchedulerState = errors.New("quic: invalid packet scheduler state")

// PacketSchedulerConfig identifies the peer and local connection IDs used in
// protected packet headers. One scheduler must own packet emission for a
// ConnectionCore so queued frames are never selected by competing writers.
type PacketSchedulerConfig struct {
	Core                    *ConnectionCore
	Version                 uint32
	DestinationConnectionID []byte
	SourceConnectionID      []byte
	InitialToken            []byte
	MaxPacketSize           int
}

// PacketScheduler serializes packet construction and reliable-frame commits.
// It does not own a UDP socket; the caller writes PreparedPacket.Datagram and
// then commits it, or abandons it if the write failed.
type PacketScheduler struct {
	mu      sync.Mutex
	core    *ConnectionCore
	version uint32
	dcid    []byte
	scid    []byte
	token   []byte
	maxSize int
	pending *PreparedPacket
}

// PreparedPacket is immutable packet data plus the state needed to commit a
// successful UDP write. Datagram is read-only and must not be modified.
type PreparedPacket struct {
	Datagram []byte
	Number   uint64
	Level    tls.QUICEncryptionLevel

	scheduler    *PacketScheduler
	space        PacketNumberSpaceKind
	frameIDs     []uint64
	withACK      bool
	ackGen       uint64
	crypto       bool
	ackEliciting bool
	inFlight     bool
	committed    bool
	sub          []*PreparedPacket
}

// AckEliciting reports whether transmitting this packet starts recovery
// tracking and can reset the connection idle timer.
func (p *PreparedPacket) AckEliciting() bool { return p != nil && p.ackEliciting }

func NewPacketScheduler(config PacketSchedulerConfig) (*PacketScheduler, error) {
	if config.Core == nil || config.Version != Version1 && config.Version != Version2 ||
		len(config.DestinationConnectionID) > MaxConnectionIDLength || len(config.SourceConnectionID) > MaxConnectionIDLength ||
		uint64(len(config.InitialToken)) > MaxVarint {
		return nil, ErrPacketSchedulerState
	}
	maxSize := config.MaxPacketSize
	if maxSize == 0 {
		maxSize = DefaultMaxDatagramSize
	}
	if maxSize < DefaultMaxDatagramSize || maxSize > MaxUDPPayloadSize {
		return nil, ErrPacketSize
	}
	return &PacketScheduler{
		core: config.Core, version: config.Version,
		dcid:  append([]byte(nil), config.DestinationConnectionID...),
		scid:  append([]byte(nil), config.SourceConnectionID...),
		token: append([]byte(nil), config.InitialToken...), maxSize: maxSize,
	}, nil
}

// SetDestinationConnectionID updates the peer destination CID (used by clients
// after receiving the server's Initial/Handshake Source Connection ID).
func (s *PacketScheduler) SetDestinationConnectionID(dcid []byte) {
	if s == nil || len(dcid) > MaxConnectionIDLength {
		return
	}
	s.mu.Lock()
	s.dcid = append(s.dcid[:0], dcid...)
	s.mu.Unlock()
}

// SetMaxPacketSize updates the outbound datagram size ceiling (for PLPMTUD
// probing or blackhole fallback to DefaultMaxDatagramSize).
func (s *PacketScheduler) SetMaxPacketSize(size int) error {
	if s == nil {
		return ErrPacketSchedulerState
	}
	if size < DefaultMaxDatagramSize || size > MaxUDPPayloadSize {
		return ErrPacketSize
	}
	s.mu.Lock()
	s.maxSize = size
	s.mu.Unlock()
	return nil
}

// ApplyRetry switches subsequent Initial packets to the Retry source CID and
// token. It fails while a previously prepared packet is awaiting commit.
func (s *PacketScheduler) ApplyRetry(dcid, token []byte) error {
	if s == nil || len(dcid) == 0 || len(dcid) > MaxConnectionIDLength ||
		len(token) == 0 || uint64(len(token)) > MaxVarint {
		return ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return ErrPacketSchedulerState
	}
	s.dcid = append(s.dcid[:0], dcid...)
	s.token = append(s.token[:0], token...)
	return nil
}

// PrepareNext selects and protects one packet. Only one packet may be
// prepared at a time; call Commit after a successful socket write or Abandon
// after an attempted write whose delivery is uncertain. Use AbandonUnsent only
// when the packet was rejected before any socket write was attempted.
func (s *PacketScheduler) PrepareNext(now time.Time) (*PreparedPacket, bool, error) {
	if s == nil || s.core == nil {
		return nil, false, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return nil, false, ErrPacketSchedulerState
	}
	for _, candidate := range []struct {
		level tls.QUICEncryptionLevel
		space PacketNumberSpaceKind
		typ   PacketType
	}{
		{tls.QUICEncryptionLevelInitial, PacketNumberSpaceInitial, PacketInitial},
		{tls.QUICEncryptionLevelHandshake, PacketNumberSpaceHandshake, PacketHandshake},
		{tls.QUICEncryptionLevelApplication, PacketNumberSpaceApplication, PacketShortHeader},
	} {
		key := s.core.WriteKey(candidate.level)
		if key == nil {
			continue
		}
		prepared, ok, err := s.prepareLevel(candidate.level, candidate.space, candidate.typ, key, now, false)
		if err != nil {
			return nil, false, err
		}
		if ok {
			s.pending = prepared
			return prepared, true, nil
		}
	}
	return nil, false, nil
}

// PrepareCoalesced selects and protects up to one coalesced UDP datagram
// (combining Initial, Handshake, and/or Application packets within MaxPacketSize
// per RFC 9000 §12.2). Call Commit or Abandon on the returned packet as usual.
func (s *PacketScheduler) PrepareCoalesced(now time.Time) (*PreparedPacket, bool, error) {
	if s == nil || s.core == nil {
		return nil, false, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return nil, false, ErrPacketSchedulerState
	}
	maxDatagramSize := s.effectiveMaxSizeLocked()
	candidates := []struct {
		level tls.QUICEncryptionLevel
		space PacketNumberSpaceKind
		typ   PacketType
	}{
		{tls.QUICEncryptionLevelInitial, PacketNumberSpaceInitial, PacketInitial},
		{tls.QUICEncryptionLevelHandshake, PacketNumberSpaceHandshake, PacketHandshake},
		{tls.QUICEncryptionLevelApplication, PacketNumberSpaceApplication, PacketShortHeader},
	}
	var batch []*PreparedPacket
	totalLen := 0
	inFlightBytes := 0
	for _, cand := range candidates {
		key := s.core.WriteKey(cand.level)
		if key == nil {
			continue
		}
		prepared, ok, err := s.prepareLevel(cand.level, cand.space, cand.typ, key, now, false)
		if err != nil {
			if len(batch) == 0 {
				return nil, false, err
			}
			break
		}
		if !ok {
			continue
		}
		// Each sub-packet is prepared before any is committed, so its local
		// congestion check cannot account for bytes already selected for this
		// datagram. Enforce the shared cwnd against the whole coalesced batch.
		if prepared.inFlight && !s.core.CanSend(cand.space, inFlightBytes+len(prepared.Datagram)) {
			if err := s.releaseUnsentLocked(prepared); err != nil {
				return nil, false, err
			}
			break
		}
		if len(batch) > 0 && totalLen+len(prepared.Datagram) > maxDatagramSize {
			if err := s.releaseUnsentLocked(prepared); err != nil {
				return nil, false, err
			}
			break
		}
		batch = append(batch, prepared)
		totalLen += len(prepared.Datagram)
		if prepared.inFlight {
			inFlightBytes += len(prepared.Datagram)
		}
		if cand.typ == PacketShortHeader {
			break
		}
	}
	if len(batch) == 0 {
		return nil, false, nil
	}
	if len(batch) == 1 {
		s.pending = batch[0]
		return batch[0], true, nil
	}
	datagram := make([]byte, 0, totalLen)
	anyInFlight := false
	anyAckEliciting := false
	for _, p := range batch {
		datagram = append(datagram, p.Datagram...)
		if p.inFlight {
			anyInFlight = true
		}
		if p.ackEliciting {
			anyAckEliciting = true
		}
	}
	combined := &PreparedPacket{
		Datagram:     datagram,
		Number:       batch[len(batch)-1].Number,
		Level:        batch[len(batch)-1].Level,
		scheduler:    s,
		inFlight:     anyInFlight,
		ackEliciting: anyAckEliciting,
		sub:          batch,
	}
	s.pending = combined
	return combined, true, nil
}

// PrepareProbe constructs the next packet only in the packet-number space
// selected by a PTO event.
func (s *PacketScheduler) PrepareProbe(space PacketNumberSpaceKind, now time.Time) (*PreparedPacket, bool, error) {
	if s == nil || s.core == nil || space > PacketNumberSpaceApplication {
		return nil, false, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return nil, false, ErrPacketSchedulerState
	}
	candidate := struct {
		level tls.QUICEncryptionLevel
		typ   PacketType
	}{
		typ: PacketInitial,
	}
	switch space {
	case PacketNumberSpaceInitial:
		candidate.level, candidate.typ = tls.QUICEncryptionLevelInitial, PacketInitial
	case PacketNumberSpaceHandshake:
		candidate.level, candidate.typ = tls.QUICEncryptionLevelHandshake, PacketHandshake
	case PacketNumberSpaceApplication:
		candidate.level, candidate.typ = tls.QUICEncryptionLevelApplication, PacketShortHeader
	}
	key := s.core.WriteKey(candidate.level)
	if key == nil {
		return nil, false, ErrEncryptionLevel
	}
	prepared, ok, err := s.prepareLevel(candidate.level, space, candidate.typ, key, now, true)
	if err != nil || !ok {
		return prepared, ok, err
	}
	s.pending = prepared
	return prepared, true, nil
}

// PreparePathPacket builds an ACK-eliciting 1-RTT packet containing one path
// validation frame without draining the connection's application queue.
func (s *PacketScheduler) PreparePathPacket(frame []byte, now time.Time) (*PreparedPacket, bool, error) {
	if s == nil || s.core == nil || len(frame) == 0 {
		return nil, false, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil {
		return nil, false, ErrPacketSchedulerState
	}
	maxSize := s.effectiveMaxSizeLocked()
	key := s.core.WriteKey(tls.QUICEncryptionLevelApplication)
	if key == nil {
		return nil, false, ErrEncryptionLevel
	}
	pn, err := s.core.ReservePacketNumber(PacketNumberSpaceApplication)
	if err != nil {
		return nil, false, err
	}
	largestAcked, hasLargestAcked := s.core.LargestAcknowledged(PacketNumberSpaceApplication)
	spec := ProtectedPacketSpec{
		Type: PacketShortHeader, Version: s.version,
		DestinationConnectionID: s.dcid,
		PacketNumber:            pn,
		LargestAcknowledged:     largestAcked, HasLargestAcknowledged: hasLargestAcked,
		KeyPhase: s.core.WriteKeyPhase(), MaxPacketSize: maxSize,
	}
	datagram, err := BuildProtectedPacket(key, spec, frame)
	if err != nil {
		if releaseErr := s.releasePacketNumberLocked(PacketNumberSpaceApplication, pn); releaseErr != nil {
			return nil, false, errors.Join(err, releaseErr)
		}
		return nil, false, err
	}
	if !s.core.CanSend(PacketNumberSpaceApplication, len(datagram)) {
		if err := s.releasePacketNumberLocked(PacketNumberSpaceApplication, pn); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}
	prepared := &PreparedPacket{
		Datagram: datagram, Number: pn, Level: tls.QUICEncryptionLevelApplication,
		scheduler: s, space: PacketNumberSpaceApplication,
		ackEliciting: true, inFlight: true,
	}
	s.pending = prepared
	return prepared, true, nil
}

func (s *PacketScheduler) prepareLevel(level tls.QUICEncryptionLevel, space PacketNumberSpaceKind, packetType PacketType, key *PacketKey, now time.Time, probe bool) (*PreparedPacket, bool, error) {
	const headerReserve = 80 // Covers maximum CIDs, packet number, tag and framing.
	maxSize := s.effectiveMaxSizeLocked()
	frameBudget := maxSize - headerReserve
	ackWire, ackGeneration, withACK, err := s.ackWire(space, now, frameBudget)
	if err != nil {
		return nil, false, err
	}

	var frames []OutboundFrame
	var cryptoQueue bool
	var queueCandidates []*ReliableFrameQueue
	if level == tls.QUICEncryptionLevelApplication {
		queueCandidates = []*ReliableFrameQueue{s.core.cryptoQueues[int(level)], s.core.appQueue}
	} else {
		queueCandidates = []*ReliableFrameQueue{s.core.cryptoQueues[int(level)]}
	}
	var tooLarge error
	for index, queue := range queueCandidates {
		candidateFrames, _, pendingErr := queue.Pending(frameBudget - len(ackWire))
		if errors.Is(pendingErr, ErrReliableFrameTooLarge) {
			tooLarge = pendingErr
			continue
		}
		if pendingErr != nil {
			return nil, false, pendingErr
		}
		if len(candidateFrames) != 0 {
			frames = candidateFrames
			cryptoQueue = level != tls.QUICEncryptionLevelApplication || index == 0
			break
		}
	}
	if len(frames) == 0 && !withACK && tooLarge != nil {
		return nil, false, tooLarge
	}
	if !withACK && len(frames) == 0 {
		return nil, false, nil
	}

	plaintext := append([]byte(nil), ackWire...)
	frameIDs := make([]uint64, 0, len(frames))
	for _, frame := range frames {
		plaintext = append(plaintext, frame.Wire...)
		frameIDs = append(frameIDs, frame.ID)
	}

	packetNumber, err := s.core.ReservePacketNumber(space)
	if err != nil {
		return nil, false, err
	}
	largestAcked, hasLargestAcked := s.core.LargestAcknowledged(space)
	spec := ProtectedPacketSpec{
		Type: packetType, Version: s.version,
		DestinationConnectionID: s.dcid,
		PacketNumber:            packetNumber,
		LargestAcknowledged:     largestAcked, HasLargestAcknowledged: hasLargestAcked,
		KeyPhase:      packetType == PacketShortHeader && s.core.WriteKeyPhase(),
		MaxPacketSize: maxSize,
	}
	if packetType != PacketShortHeader {
		spec.SourceConnectionID = s.scid
		if packetType == PacketInitial {
			spec.Token = s.token
		}
	}
	if packetType == PacketInitial {
		spec.MinPacketSize = DefaultMaxDatagramSize
	}
	datagram, err := BuildProtectedPacket(key, spec, plaintext)
	if err != nil {
		if releaseErr := s.releasePacketNumberLocked(space, packetNumber); releaseErr != nil {
			return nil, false, errors.Join(err, releaseErr)
		}
		return nil, false, err
	}
	packetInFlight := len(frameIDs) != 0 || packetType == PacketInitial
	if packetInFlight && !probe && !s.core.CanSend(space, len(datagram)) {
		if !withACK {
			if err := s.releasePacketNumberLocked(space, packetNumber); err != nil {
				return nil, false, err
			}
			return nil, false, nil
		}
		if len(frameIDs) != 0 {
			// Keep the ACK, but do not send stream or CRYPTO data that would
			// exceed cwnd. An Initial ACK still carries minimum-size padding and
			// therefore remains in flight, so it must pass the check as well.
			datagram, err = BuildProtectedPacket(key, spec, ackWire)
			if err != nil {
				if releaseErr := s.releasePacketNumberLocked(space, packetNumber); releaseErr != nil {
					return nil, false, errors.Join(err, releaseErr)
				}
				return nil, false, err
			}
			frameIDs = nil
			cryptoQueue = false
		}
		packetInFlight = packetType == PacketInitial
		if packetInFlight && !s.core.CanSend(space, len(datagram)) {
			if err := s.releasePacketNumberLocked(space, packetNumber); err != nil {
				return nil, false, err
			}
			return nil, false, nil
		}
	}
	ackEliciting := len(frameIDs) != 0
	return &PreparedPacket{
		Datagram: datagram, Number: packetNumber, Level: level,
		scheduler: s, space: space, frameIDs: frameIDs, withACK: withACK,
		ackGen: ackGeneration, crypto: cryptoQueue, ackEliciting: ackEliciting,
		inFlight: packetInFlight,
	}, true, nil
}

// PrepareClosePacket builds a protected packet containing closeFrame at the
// highest available write encryption level (Application, Handshake, or Initial).
func (s *PacketScheduler) PrepareClosePacket(closeFrame []byte) ([]byte, error) {
	if s == nil || s.core == nil || len(closeFrame) == 0 {
		return nil, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	maxSize := s.effectiveMaxSizeLocked()
	for _, candidate := range []struct {
		level tls.QUICEncryptionLevel
		space PacketNumberSpaceKind
		typ   PacketType
	}{
		{tls.QUICEncryptionLevelApplication, PacketNumberSpaceApplication, PacketShortHeader},
		{tls.QUICEncryptionLevelHandshake, PacketNumberSpaceHandshake, PacketHandshake},
		{tls.QUICEncryptionLevelInitial, PacketNumberSpaceInitial, PacketInitial},
	} {
		key := s.core.WriteKey(candidate.level)
		if key == nil {
			continue
		}
		pn, err := s.core.ReservePacketNumber(candidate.space)
		if err != nil {
			return nil, err
		}
		largestAcked, hasLargestAcked := s.core.LargestAcknowledged(candidate.space)
		spec := ProtectedPacketSpec{
			Type: candidate.typ, Version: s.version,
			DestinationConnectionID: s.dcid,
			PacketNumber:            pn,
			LargestAcknowledged:     largestAcked, HasLargestAcknowledged: hasLargestAcked,
			KeyPhase:      candidate.typ == PacketShortHeader && s.core.WriteKeyPhase(),
			MaxPacketSize: maxSize,
		}
		if candidate.typ != PacketShortHeader {
			spec.SourceConnectionID = s.scid
			if candidate.typ == PacketInitial {
				spec.Token = s.token
			}
		}
		datagram, err := BuildProtectedPacket(key, spec, closeFrame)
		if err != nil {
			if releaseErr := s.releasePacketNumberLocked(candidate.space, pn); releaseErr != nil {
				return nil, errors.Join(err, releaseErr)
			}
			return nil, err
		}
		return datagram, nil
	}
	return nil, ErrEncryptionLevel
}

// effectiveMaxSizeLocked combines the local datagram limit with the peer's
// advertised receive limit. Transport parameters are absent before the TLS
// handshake, in which case the local limit is used.
func (s *PacketScheduler) effectiveMaxSizeLocked() int {
	maxSize := s.maxSize
	if peerLimit, ok := s.core.PeerMaxUDPPayloadSize(); ok && peerLimit < uint64(maxSize) {
		maxSize = int(peerLimit)
	}
	return maxSize
}

func (s *PacketScheduler) releasePacketNumberLocked(space PacketNumberSpaceKind, number uint64) error {
	return s.core.ReleasePacketNumbers([]PacketNumberReservation{{Space: space, Number: number}})
}

func (s *PacketScheduler) releaseUnsentLocked(packet *PreparedPacket) error {
	reservations := make([]PacketNumberReservation, 0, len(packet.sub)+1)
	if len(packet.sub) != 0 {
		for _, sub := range packet.sub {
			reservations = append(reservations, PacketNumberReservation{Space: sub.space, Number: sub.Number})
		}
	} else {
		reservations = append(reservations, PacketNumberReservation{Space: packet.space, Number: packet.Number})
	}
	return s.core.ReleasePacketNumbers(reservations)
}

func (s *PacketScheduler) ackWire(space PacketNumberSpaceKind, now time.Time, limit int) ([]byte, uint64, bool, error) {
	if limit <= 0 {
		return nil, 0, false, nil
	}
	wire, generation, pending, err := s.core.AckSnapshot(space, now, 3)
	if err != nil {
		return nil, 0, false, err
	}
	if !pending {
		return nil, generation, false, nil
	}
	if len(wire) > limit {
		return nil, 0, false, ErrPacketSize
	}
	return wire, generation, true, nil
}

// Commit records a successfully transmitted packet for loss recovery and
// acknowledges the included receive ranges. sentAt must be the actual UDP
// write completion time.
func (s *PacketScheduler) Commit(packet *PreparedPacket, sentAt time.Time) error {
	if s == nil || packet == nil {
		return ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if packet.scheduler != s || s.pending != packet || packet.committed {
		return ErrPacketSchedulerState
	}
	if len(packet.sub) > 0 {
		var firstErr error
		for _, sub := range packet.sub {
			if err := s.commitOneLocked(sub, sentAt); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if packet.ackEliciting {
			s.core.OnPacedSend(len(packet.Datagram), sentAt)
		}
		packet.committed = true
		s.pending = nil
		return firstErr
	}
	err := s.commitOneLocked(packet, sentAt)
	if packet.ackEliciting {
		s.core.OnPacedSend(len(packet.Datagram), sentAt)
	}
	packet.committed = true
	s.pending = nil
	return err
}

func (s *PacketScheduler) commitOneLocked(packet *PreparedPacket, sentAt time.Time) error {
	sent := SentPacket{
		Number: packet.Number, SentAt: sentAt, Bytes: len(packet.Datagram),
		AckEliciting: packet.ackEliciting, InFlight: packet.inFlight,
	}
	var err error
	if len(packet.frameIDs) == 0 {
		err = s.core.RecordPacketSent(packet.space, sent)
	} else if packet.Level == tls.QUICEncryptionLevelApplication && !packet.crypto {
		err = s.core.RecordApplicationPacketSent(sent, packet.frameIDs)
	} else {
		err = s.core.RecordCryptoPacketSent(packet.Level, sent, packet.frameIDs)
	}
	if err == nil && packet.withACK {
		s.core.AckSentIfGeneration(packet.space, packet.ackGen)
	}
	return err
}

// Abandon resolves a prepared packet after an attempted write whose result is
// uncertain. It records the packet as possibly sent so a peer ACK is valid,
// but leaves reliable frames and ACK ranges pending for safe retransmission.
func (s *PacketScheduler) Abandon(packet *PreparedPacket) error {
	if s == nil || packet == nil {
		return ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if packet.scheduler != s || s.pending != packet || packet.committed {
		return ErrPacketSchedulerState
	}
	sentAt := time.Now()
	var firstErr error
	if len(packet.sub) != 0 {
		for _, sub := range packet.sub {
			if err := s.recordPossiblySentLocked(sub, sentAt); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	} else if err := s.recordPossiblySentLocked(packet, sentAt); err != nil {
		firstErr = err
	}
	if packet.ackEliciting {
		s.core.OnPacedSend(len(packet.Datagram), sentAt)
	}
	packet.committed = true
	s.pending = nil
	return firstErr
}

func (s *PacketScheduler) recordPossiblySentLocked(packet *PreparedPacket, sentAt time.Time) error {
	return s.core.RecordPacketSent(packet.space, SentPacket{
		Number: packet.Number, SentAt: sentAt, Bytes: len(packet.Datagram),
		AckEliciting: packet.ackEliciting, InFlight: packet.inFlight,
	})
}

// AbandonUnsent releases packet numbers for a prepared packet that was
// definitively rejected before any socket write was attempted. Do not use it
// after WriteTo returns an error, since transmission may be uncertain.
func (s *PacketScheduler) AbandonUnsent(packet *PreparedPacket) error {
	if s == nil || packet == nil {
		return ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if packet.scheduler != s || s.pending != packet || packet.committed {
		return ErrPacketSchedulerState
	}
	if err := s.releaseUnsentLocked(packet); err != nil {
		return err
	}
	packet.committed = true
	s.pending = nil
	return nil
}
