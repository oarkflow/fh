package quic

import "time"

const (
	PacketReplayWindowBits = 4096
	packetReplayWords      = PacketReplayWindowBits / 64
)

type PacketNumberSpaceKind uint8

const (
	PacketNumberSpaceInitial PacketNumberSpaceKind = iota
	PacketNumberSpaceHandshake
	PacketNumberSpaceApplication
)

type PacketDisposition uint8

const (
	PacketAccepted PacketDisposition = iota
	PacketDuplicate
	PacketTooOld
	PacketNumberInvalid
)

// PacketNumberSpace tracks packet replay state and ACK ranges for one QUIC
// packet-number space. Keep one instance for Initial, Handshake, and 1-RTT;
// 0-RTT shares the Application space. It is connection-goroutine confined.
type PacketNumberSpace struct {
	kind       PacketNumberSpaceKind
	largest    uint64
	hasLargest bool
	replay     [packetReplayWords]uint64
	ackReplay  [packetReplayWords]uint64
	acks       AckTracker
	ecnCounts  [3]uint64
	hasECN     bool
}

func NewPacketNumberSpace(kind PacketNumberSpaceKind) *PacketNumberSpace {
	return &PacketNumberSpace{kind: kind}
}

func (s *PacketNumberSpace) Kind() PacketNumberSpaceKind {
	if s == nil {
		return PacketNumberSpaceInitial
	}
	return s.kind
}

func (s *PacketNumberSpace) LargestReceived() (uint64, bool) {
	if s == nil {
		return 0, false
	}
	return s.largest, s.hasLargest
}

// Record commits one successfully processed packet number. The fixed replay
// bitmap keeps duplicate checks bounded even after old ACK ranges are evicted.
func (s *PacketNumberSpace) Record(packetNumber uint64, ackEliciting bool, receivedAt time.Time) PacketDisposition {
	disposition := s.Check(packetNumber)
	if disposition == PacketDuplicate {
		if s.wasAckEliciting(packetNumber) {
			s.acks.Record(packetNumber, true, receivedAt)
		}
		return disposition
	}
	if disposition != PacketAccepted {
		return disposition
	}
	if !s.hasLargest {
		s.hasLargest = true
		s.largest = packetNumber
		s.replay[0] = 1
		if ackEliciting {
			s.ackReplay[0] = 1
		}
		s.acks.Record(packetNumber, ackEliciting, receivedAt)
		return PacketAccepted
	}
	if packetNumber > s.largest {
		delta := packetNumber - s.largest
		s.shiftReplay(delta)
		s.largest = packetNumber
		s.replay[0] |= 1
		if ackEliciting {
			s.ackReplay[0] |= 1
		}
		s.acks.Record(packetNumber, ackEliciting, receivedAt)
		return PacketAccepted
	}
	distance := s.largest - packetNumber
	word, bit := distance/64, distance%64
	s.replay[word] |= uint64(1) << bit
	if ackEliciting {
		s.ackReplay[word] |= uint64(1) << bit
	}
	s.acks.Record(packetNumber, ackEliciting, receivedAt)
	return PacketAccepted
}

func (s *PacketNumberSpace) wasAckEliciting(packetNumber uint64) bool {
	if s == nil || !s.hasLargest || packetNumber > s.largest {
		return false
	}
	distance := s.largest - packetNumber
	if distance >= PacketReplayWindowBits {
		return false
	}
	return s.ackReplay[distance/64]&(uint64(1)<<(distance%64)) != 0
}

// Check returns whether packetNumber is new without changing replay or ACK
// state. This lets a receive path parse and validate every frame before it
// commits the packet number.
func (s *PacketNumberSpace) Check(packetNumber uint64) PacketDisposition {
	if s == nil || packetNumber > MaxVarint {
		return PacketNumberInvalid
	}
	if !s.hasLargest || packetNumber > s.largest {
		return PacketAccepted
	}
	distance := s.largest - packetNumber
	if distance >= PacketReplayWindowBits {
		return PacketTooOld
	}
	if s.replay[distance/64]&(uint64(1)<<(distance%64)) != 0 {
		return PacketDuplicate
	}
	return PacketAccepted
}

func (s *PacketNumberSpace) shiftReplay(delta uint64) {
	shiftReplayBits(&s.replay, delta)
	shiftReplayBits(&s.ackReplay, delta)
}

func shiftReplayBits(bitmap *[packetReplayWords]uint64, delta uint64) {
	if delta >= PacketReplayWindowBits {
		clear(bitmap[:])
		return
	}
	wordShift := int(delta / 64)
	bitShift := uint(delta % 64)
	for i := len(bitmap) - 1; i >= 0; i-- {
		src := i - wordShift
		var value uint64
		if src >= 0 {
			value = bitmap[src] << bitShift
			if bitShift != 0 && src > 0 {
				value |= bitmap[src-1] >> (64 - bitShift)
			}
		}
		bitmap[i] = value
	}
}

func (s *PacketNumberSpace) ShouldAck() bool {
	return s != nil && s.acks.ShouldAck()
}

func (s *PacketNumberSpace) AckRanges() []AckRange {
	if s == nil {
		return nil
	}
	return s.acks.Ranges()
}

func (s *PacketNumberSpace) AppendAck(dst []byte, now time.Time, ackDelayExponent uint8, ecn *[3]uint64) ([]byte, error) {
	if s == nil {
		return dst, ErrMalformedFrame
	}
	return s.acks.AppendFrame(dst, now, ackDelayExponent, ecn)
}

func (s *PacketNumberSpace) AckSent() {
	if s != nil {
		s.acks.Consume()
	}
}

func (s *PacketNumberSpace) AckGeneration() uint64 {
	if s == nil {
		return 0
	}
	return s.acks.Generation()
}

func (s *PacketNumberSpace) AckSentIfGeneration(generation uint64) bool {
	return s != nil && s.acks.ConsumeIfGeneration(generation)
}

// RecordECN increments the ECN counter for a received IP ECN codepoint
// (0x02=ECT(0), 0x01=ECT(1), 0x03=CE).
func (s *PacketNumberSpace) RecordECN(codepoint uint8) {
	if s == nil {
		return
	}
	switch codepoint & 0x03 {
	case 0x02:
		s.ecnCounts[0]++
		s.hasECN = true
	case 0x01:
		s.ecnCounts[1]++
		s.hasECN = true
	case 0x03:
		s.ecnCounts[2]++
		s.hasECN = true
	}
}

// ECN returns the accumulated ECN counters when any ECN-marked packet has been
// recorded, or nil otherwise.
func (s *PacketNumberSpace) ECN() *[3]uint64 {
	if s == nil || !s.hasECN {
		return nil
	}
	cp := s.ecnCounts
	return &cp
}
