package quic

import (
	"errors"
	"sync"
	"time"

	"crypto/tls"
)

var ErrPacketSchedulerState = errors.New("quic: invalid packet scheduler state")

const maxReusableScheduledFrames = 256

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
	mu                  sync.Mutex
	core                *ConnectionCore
	version             uint32
	dcid                []byte
	scid                []byte
	token               []byte
	maxSize             int
	pending             *PreparedPacket
	pendingScratch      []OutboundFrame
	prober              *MTUProber
	probeInFlight       map[uint64]int
	nonProbeLargeLosses int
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
	mtuProbe     bool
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
	s := &PacketScheduler{
		core: config.Core, version: config.Version,
		dcid:  append([]byte(nil), config.DestinationConnectionID...),
		scid:  append([]byte(nil), config.SourceConnectionID...),
		token: append([]byte(nil), config.InitialToken...), maxSize: DefaultMaxDatagramSize,
		probeInFlight: make(map[uint64]int),
	}
	s.prober = NewMTUProber(s, maxSize)
	return s, nil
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

// DestinationConnectionID returns a copy of the peer CID used for outgoing
// packets.
func (s *PacketScheduler) DestinationConnectionID() []byte {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.dcid...)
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
	defer s.mu.Unlock()
	s.maxSize = size
	if s.prober == nil {
		return nil
	}
	p := s.prober
	oldLimit := p.maxSize
	p.maxSize = size
	p.candidates = mtuProbeCandidates(size)
	if size < p.searchMax {
		p.searchMax = size
	} else if size > oldLimit && p.searchMax == oldLimit {
		// The previous search ceiling was the configured limit, not a
		// suspected path black hole. A larger configured ceiling can extend it.
		p.searchMax = size
	}
	if p.currentMTU > size {
		p.currentMTU = size
	}
	if p.searchMax < p.currentMTU {
		p.searchMax = p.currentMTU
	}
	if p.customProbe <= p.currentMTU || p.customProbe > p.searchMax {
		p.customProbe = 0
	}
	p.nextIdx = 0
	for p.nextIdx < len(p.candidates) && p.candidates[p.nextIdx] <= p.currentMTU {
		p.nextIdx++
	}
	p.probeLosses = 0
	return nil
}

// MTUProber implements conservative DPLPMTUD stepping (RFC 8899 / RFC 9000 §14.3)
// with automatic fallback to DefaultMaxDatagramSize on consecutive probe losses.
type MTUProber struct {
	sched       *PacketScheduler
	baseMTU     int
	currentMTU  int
	candidates  []int
	nextIdx     int
	probeLosses int
	maxSize     int
	searchMax   int
	customProbe int
}

// NewMTUProber creates a DPLPMTUD prober bounded by maxAllowedSize.
func NewMTUProber(sched *PacketScheduler, maxAllowedSize int) *MTUProber {
	if maxAllowedSize < DefaultMaxDatagramSize {
		maxAllowedSize = DefaultMaxDatagramSize
	}
	if maxAllowedSize > MaxUDPPayloadSize {
		maxAllowedSize = MaxUDPPayloadSize
	}
	candidates := mtuProbeCandidates(maxAllowedSize)
	return &MTUProber{
		sched:      sched,
		baseMTU:    DefaultMaxDatagramSize,
		currentMTU: DefaultMaxDatagramSize,
		candidates: candidates,
		maxSize:    maxAllowedSize,
		searchMax:  maxAllowedSize,
	}
}

func mtuProbeCandidates(maxAllowedSize int) []int {
	var candidates []int
	for _, candidate := range []int{1350, 1452, maxAllowedSize} {
		if candidate > DefaultMaxDatagramSize && candidate <= maxAllowedSize {
			if len(candidates) == 0 || candidates[len(candidates)-1] != candidate {
				candidates = append(candidates, candidate)
			}
		}
	}
	return candidates
}

// NextProbeSize returns the next candidate MTU to probe, or (0, false) when
// probing has reached the ceiling or search is complete.
func (p *MTUProber) NextProbeSize() (int, bool) {
	if p == nil {
		return 0, false
	}
	if p.customProbe > p.currentMTU && p.customProbe <= p.searchMax {
		return p.customProbe, true
	}
	for p.nextIdx < len(p.candidates) && (p.candidates[p.nextIdx] <= p.currentMTU || p.candidates[p.nextIdx] > p.searchMax) {
		p.nextIdx++
	}
	if p.nextIdx >= len(p.candidates) {
		return 0, false
	}
	return p.candidates[p.nextIdx], true
}

// OnProbeAcked promotes CurrentMTU and advances either the candidate list or
// the binary-search refinement interval.
func (p *MTUProber) OnProbeAcked(size int) {
	if p == nil || size <= p.currentMTU || size > p.searchMax {
		return
	}
	p.currentMTU = size
	p.probeLosses = 0
	if p.customProbe == size {
		p.customProbe = 0
		if p.searchMax-p.currentMTU >= 32 {
			mid := (p.currentMTU + p.searchMax) / 2
			if mid > p.currentMTU && mid <= p.searchMax {
				p.customProbe = mid
			}
		}
		return
	}
	if p.nextIdx < len(p.candidates) && p.candidates[p.nextIdx] == size {
		p.nextIdx++
	}
}

// OnProbeLost records a probe loss. After two consecutive losses at the same
// probe size, it narrows the search ceiling and binary-searches between
// currentMTU and the failed probe size instead of discarding a confirmed MTU.
func (p *MTUProber) OnProbeLost() {
	if p == nil {
		return
	}
	p.probeLosses++
	if p.probeLosses < 2 {
		return
	}
	failedSize, ok := p.NextProbeSize()
	if !ok {
		p.ForceFallback()
		return
	}
	p.probeLosses = 0
	p.customProbe = 0
	if failedSize-1 < p.searchMax {
		p.searchMax = failedSize - 1
	}
	if p.searchMax-p.currentMTU >= 32 {
		mid := (p.currentMTU + p.searchMax) / 2
		if mid > p.currentMTU && mid <= p.searchMax {
			p.customProbe = mid
			return
		}
	}
	p.nextIdx = len(p.candidates)
}

// ForceFallback drops CurrentMTU back to baseMTU (1200) and stops probing
// after path black-hole detection.
func (p *MTUProber) ForceFallback() {
	if p == nil {
		return
	}
	p.currentMTU = p.baseMTU
	p.searchMax = p.baseMTU
	p.customProbe = 0
	p.nextIdx = len(p.candidates)
}

// CurrentMTU returns the active confirmed MTU from the scheduler's prober.
func (p *MTUProber) CurrentMTU() int {
	if p == nil {
		return DefaultMaxDatagramSize
	}
	return p.currentMTU
}

// OnRecovery feeds ACK and loss results back into the scheduler's DPLPMTUD prober.
func (s *PacketScheduler) OnRecovery(res RecoveryResult) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prober == nil {
		return
	}
	for _, acked := range res.Acknowledged {
		size, ok := s.probeInFlight[acked.Number]
		if ok {
			delete(s.probeInFlight, acked.Number)
			s.prober.OnProbeAcked(size)
			s.maxSize = s.prober.CurrentMTU()
			if size > DefaultMaxDatagramSize {
				s.nonProbeLargeLosses = 0
			}
		} else if !acked.MTUProbe && acked.Bytes > DefaultMaxDatagramSize {
			s.nonProbeLargeLosses = 0
		}
	}
	for _, lost := range res.Lost {
		_, ok := s.probeInFlight[lost.Number]
		if ok {
			delete(s.probeInFlight, lost.Number)
			s.prober.OnProbeLost()
			s.maxSize = s.prober.CurrentMTU()
		} else if !lost.MTUProbe && lost.Bytes > DefaultMaxDatagramSize {
			s.nonProbeLargeLosses++
			if s.nonProbeLargeLosses >= 3 {
				s.prober.ForceFallback()
				s.maxSize = s.prober.CurrentMTU()
				s.nonProbeLargeLosses = 0
			}
		}
	}
}

// CurrentMTU returns the scheduler's current confirmed PLPMTUD size.
func (s *PacketScheduler) CurrentMTU() int {
	if s == nil {
		return DefaultMaxDatagramSize
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prober == nil {
		return DefaultMaxDatagramSize
	}
	return s.prober.CurrentMTU()
}

// ResetPLPMTUD resets path-MTU probing back to DefaultMaxDatagramSize (e.g.
// after connection migration to a new network path).
func (s *PacketScheduler) ResetPLPMTUD() {
	if s == nil {
		return
	}
	s.mu.Lock()
	maxAllowed := s.maxSize
	if s.prober != nil {
		maxAllowed = s.prober.maxSize
	}
	s.maxSize = DefaultMaxDatagramSize
	s.nonProbeLargeLosses = 0
	clear(s.probeInFlight)
	s.prober = NewMTUProber(s, maxAllowed)
	s.mu.Unlock()
}

// ApplyRetry switches subsequent Initial packets to the Retry source CID and
// token. It fails while a previously prepared packet is awaiting commit.
func (s *PacketScheduler) ApplyRetry(dcid, token []byte) error {
	if s == nil || len(dcid) > MaxConnectionIDLength ||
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

// PrepareMTUProbe builds an ACK-eliciting 1-RTT PING packet padded to the next
// candidate size. The packet number is correlated with recovery on commit.
func (s *PacketScheduler) PrepareMTUProbe(now time.Time) (*PreparedPacket, bool, error) {
	if s == nil || s.core == nil {
		return nil, false, ErrPacketSchedulerState
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prober == nil {
		return nil, false, ErrPacketSchedulerState
	}
	if s.pending != nil || !s.core.Ready() || s.core.PacingDelay(now) > 0 || len(s.probeInFlight) > 0 {
		return nil, false, nil
	}
	size, ok := s.prober.NextProbeSize()
	if !ok {
		return nil, false, nil
	}
	if size < DefaultMaxDatagramSize || size > MaxUDPPayloadSize {
		return nil, false, ErrPacketSize
	}
	// A probe may exceed the confirmed path MTU, but must stay within the
	// configured local ceiling and the peer's advertised UDP payload limit.
	maxSize := s.prober.maxSize
	if peerLimit, ok := s.core.PeerMaxUDPPayloadSize(); ok && peerLimit < uint64(maxSize) {
		maxSize = int(peerLimit)
	}
	if size > maxSize {
		// The peer or local path ceiling cannot carry the next candidate. Keep
		// the currently confirmed size and stop probing this path.
		s.prober.nextIdx = len(s.prober.candidates)
		return nil, false, nil
	}
	key := s.core.WriteKey(tls.QUICEncryptionLevelApplication)
	if key == nil {
		return nil, false, ErrEncryptionLevel
	}
	pn, err := s.core.ReservePacketNumber(PacketNumberSpaceApplication)
	if err != nil {
		return nil, false, err
	}
	largestAcked, hasLargestAcked := s.core.LargestAcknowledged(PacketNumberSpaceApplication)
	frame, err := AppendVarint(nil, uint64(FramePing))
	if err != nil {
		if releaseErr := s.releasePacketNumberLocked(PacketNumberSpaceApplication, pn); releaseErr != nil {
			return nil, false, errors.Join(err, releaseErr)
		}
		return nil, false, err
	}
	spec := ProtectedPacketSpec{
		Type: PacketShortHeader, Version: s.version,
		DestinationConnectionID: s.dcid,
		PacketNumber:            pn,
		LargestAcknowledged:     largestAcked, HasLargestAcknowledged: hasLargestAcked,
		KeyPhase: s.core.WriteKeyPhase(), MinPacketSize: size, MaxPacketSize: maxSize,
	}
	datagram, err := BuildProtectedPacket(key, spec, frame)
	if err != nil || len(datagram) != size {
		if releaseErr := s.releasePacketNumberLocked(PacketNumberSpaceApplication, pn); releaseErr != nil {
			if err != nil {
				return nil, false, errors.Join(err, releaseErr)
			}
			return nil, false, releaseErr
		}
		if err != nil {
			return nil, false, err
		}
		return nil, false, ErrPacketSize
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
		ackEliciting: true, inFlight: true, mtuProbe: true,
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
	defer func() {
		clear(s.pendingScratch)
		if cap(s.pendingScratch) <= maxReusableScheduledFrames {
			s.pendingScratch = s.pendingScratch[:0]
		} else {
			s.pendingScratch = nil
		}
	}()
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
		candidateFrames, _, pendingErr := queue.PendingInto(s.pendingScratch, frameBudget-len(ackWire))
		s.pendingScratch = candidateFrames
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
	return s.CommitWithECN(packet, sentAt, 0)
}

// CommitWithECN records the ECN codepoint applied to the UDP datagram. A
// coalesced datagram applies the same IP codepoint to each contained QUIC
// packet.
func (s *PacketScheduler) CommitWithECN(packet *PreparedPacket, sentAt time.Time, codepoint uint8) error {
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
			if err := s.commitOneLocked(sub, sentAt, codepoint); err != nil && firstErr == nil {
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
	err := s.commitOneLocked(packet, sentAt, codepoint)
	if packet.ackEliciting {
		s.core.OnPacedSend(len(packet.Datagram), sentAt)
	}
	packet.committed = true
	s.pending = nil
	return err
}

func (s *PacketScheduler) commitOneLocked(packet *PreparedPacket, sentAt time.Time, codepoint uint8) error {
	sent := SentPacket{
		Number: packet.Number, SentAt: sentAt, Bytes: len(packet.Datagram),
		ECNCodepoint: codepoint,
		AckEliciting: packet.ackEliciting, InFlight: packet.inFlight, MTUProbe: packet.mtuProbe,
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
	if err == nil && packet.mtuProbe {
		s.probeInFlight[packet.Number] = len(packet.Datagram)
	}
	return err
}

// Abandon resolves a prepared packet after an attempted write whose result is
// uncertain. It records the packet as possibly sent so a peer ACK is valid,
// but leaves reliable frames and ACK ranges pending for safe retransmission.
func (s *PacketScheduler) Abandon(packet *PreparedPacket) error {
	return s.AbandonWithECN(packet, 0)
}

// AbandonWithECN retains the mark used by a write with an uncertain result.
func (s *PacketScheduler) AbandonWithECN(packet *PreparedPacket, codepoint uint8) error {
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
			if err := s.recordPossiblySentLocked(sub, sentAt, codepoint); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	} else if err := s.recordPossiblySentLocked(packet, sentAt, codepoint); err != nil {
		firstErr = err
	}
	if packet.ackEliciting {
		s.core.OnPacedSend(len(packet.Datagram), sentAt)
	}
	packet.committed = true
	s.pending = nil
	return firstErr
}

func (s *PacketScheduler) recordPossiblySentLocked(packet *PreparedPacket, sentAt time.Time, codepoint uint8) error {
	err := s.core.RecordPacketSent(packet.space, SentPacket{
		Number: packet.Number, SentAt: sentAt, Bytes: len(packet.Datagram),
		ECNCodepoint: codepoint,
		AckEliciting: packet.ackEliciting, InFlight: packet.inFlight, MTUProbe: packet.mtuProbe,
	})
	if err == nil && packet.mtuProbe {
		s.probeInFlight[packet.Number] = len(packet.Datagram)
	}
	return err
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
