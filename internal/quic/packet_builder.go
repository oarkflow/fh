package quic

import (
	"encoding/binary"
	"errors"
)

const MaxUDPPayloadSize = 65527

var (
	ErrPacketNumberEncoding = errors.New("quic: packet number cannot be encoded safely")
	ErrPacketSize           = errors.New("quic: protected packet exceeds size limit")
)

// ProtectedPacketSpec supplies the connection state needed to create one
// protected packet. Packet numbers must be reserved exactly once and never
// reused with the same key; PacketNumberAllocator provides monotonic values.
type ProtectedPacketSpec struct {
	Type                    PacketType
	Version                 uint32
	DestinationConnectionID []byte
	SourceConnectionID      []byte
	Token                   []byte
	PacketNumber            uint64
	LargestAcknowledged     uint64
	HasLargestAcknowledged  bool
	SpinBit                 bool
	KeyPhase                bool
	MinPacketSize           int // Initial packets are padded to at least 1200 bytes.
	MaxPacketSize           int
}

// PacketNumberAllocator reserves strictly increasing packet numbers per QUIC
// packet-number space. A reservation can be released only while the packet is
// known not to have been transmitted; attempted network writes consume it.
type PacketNumberAllocator struct {
	next      [3]uint64
	exhausted [3]bool
}

type PacketNumberReservation struct {
	Space  PacketNumberSpaceKind
	Number uint64
}

func (a *PacketNumberAllocator) Release(kind PacketNumberSpaceKind, packetNumber uint64) error {
	if a == nil || kind > PacketNumberSpaceApplication || packetNumber > MaxVarint {
		return ErrPacketNumberEncoding
	}
	if packetNumber == MaxVarint {
		if !a.exhausted[kind] {
			return ErrPacketNumberEncoding
		}
		a.exhausted[kind] = false
		return nil
	}
	if a.exhausted[kind] || a.next[kind] != packetNumber+1 {
		return ErrPacketNumberEncoding
	}
	a.next[kind] = packetNumber
	return nil
}

func (a *PacketNumberAllocator) Reserve(kind PacketNumberSpaceKind) (uint64, error) {
	if a == nil || kind > PacketNumberSpaceApplication || a.exhausted[kind] {
		return 0, ErrPacketNumberEncoding
	}
	pn := a.next[kind]
	if pn > MaxVarint {
		a.exhausted[kind] = true
		return 0, ErrPacketNumberEncoding
	}
	if pn == MaxVarint {
		a.exhausted[kind] = true
	} else {
		a.next[kind]++
	}
	return pn, nil
}

// PacketNumberLength returns the shortest packet-number field length that
// lets the peer reconstruct packetNumber from largestAcknowledged. QUIC
// requires enough bits to cover twice the unacknowledged packet-number gap.
func PacketNumberLength(packetNumber, largestAcknowledged uint64, hasLargestAcknowledged bool) (int, error) {
	if packetNumber > MaxVarint {
		return 0, ErrPacketNumberEncoding
	}
	var distance uint64
	if hasLargestAcknowledged {
		if packetNumber <= largestAcknowledged {
			return 0, ErrPacketNumberEncoding
		}
		distance = packetNumber - largestAcknowledged
	} else {
		distance = packetNumber + 1
	}
	for n := 1; n <= 4; n++ {
		if distance < uint64(1)<<(uint(n*8)-1) {
			return n, nil
		}
	}
	return 0, ErrPacketNumberEncoding
}

// BuildProtectedPacket serializes and protects one Initial, 0-RTT, Handshake,
// or 1-RTT packet. plaintext must contain complete QUIC frames. PADDING is
// appended as needed for header protection sampling and MinPacketSize.
func BuildProtectedPacket(key *PacketKey, spec ProtectedPacketSpec, plaintext []byte) ([]byte, error) {
	if key == nil || spec.PacketNumber > MaxVarint || len(spec.DestinationConnectionID) > MaxConnectionIDLength ||
		len(spec.SourceConnectionID) > MaxConnectionIDLength || uint64(len(spec.Token)) > MaxVarint {
		return nil, ErrMalformedPacket
	}
	maxSize := spec.MaxPacketSize
	if maxSize == 0 {
		maxSize = MaxUDPPayloadSize
	} else if maxSize < 0 || maxSize > MaxUDPPayloadSize {
		return nil, ErrPacketSize
	}
	if spec.MinPacketSize < 0 || spec.MinPacketSize > maxSize {
		return nil, ErrPacketSize
	}
	if len(plaintext) == 0 {
		return nil, ErrMalformedFrame
	}
	minPacketSize := spec.MinPacketSize
	if spec.Type == PacketInitial && minPacketSize < DefaultMaxDatagramSize {
		minPacketSize = DefaultMaxDatagramSize
	}
	if minPacketSize > maxSize {
		return nil, ErrPacketSize
	}
	version := spec.Version
	if version == 0 {
		version = key.version
	}
	if version != key.version {
		return nil, ErrUnsupportedVersion
	}
	pnLen, err := PacketNumberLength(spec.PacketNumber, spec.LargestAcknowledged, spec.HasLargestAcknowledged)
	if err != nil {
		return nil, err
	}
	if len(plaintext) > maxSize {
		return nil, ErrPacketSize
	}
	plain := append([]byte(nil), plaintext...)
	if len(plain)+pnLen+key.aead.Overhead() < 20 {
		plain = appendPadding(plain, 20-(len(plain)+pnLen+key.aead.Overhead()))
	}
	var prefix []byte
	isLong := spec.Type != PacketShortHeader
	if isLong {
		prefix, err = appendLongHeaderPrefix(nil, spec, version, pnLen)
	} else {
		if len(spec.SourceConnectionID) != 0 || len(spec.Token) != 0 {
			return nil, ErrMalformedPacket
		}
		first := byte(0x40 | byte(pnLen-1))
		if spec.SpinBit {
			first |= 0x20
		}
		if spec.KeyPhase {
			first |= 0x04
		}
		prefix = append(prefix, first)
		prefix = append(prefix, spec.DestinationConnectionID...)
	}
	if err != nil {
		return nil, err
	}
	pnOffset := len(prefix)
	if isLong {
		bodyLength := uint64(pnLen + len(plain) + key.aead.Overhead())
		prefix, err = AppendVarint(prefix, bodyLength)
		if err != nil {
			return nil, err
		}
		pnOffset = len(prefix)
	}
	packetNumberBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(packetNumberBytes, uint32(spec.PacketNumber))
	header := make([]byte, 0, pnOffset+pnLen)
	header = append(header, prefix...)
	header = append(header, packetNumberBytes[4-pnLen:]...)
	packet, err := key.Seal(header, pnOffset, spec.PacketNumber, plain)
	if err != nil {
		return nil, err
	}
	if minPacketSize > 0 && len(packet) < minPacketSize {
		// For a long header, increasing padding can enlarge the length varint.
		// Rebuild until both the requested packet size and protected length field
		// account for the added PADDING bytes.
		return buildPaddedProtectedPacket(key, spec, plaintext, pnLen, isLong, version, maxSize, minPacketSize)
	}
	if len(packet) > maxSize {
		return nil, ErrPacketSize
	}
	return packet, nil
}

func buildPaddedProtectedPacket(key *PacketKey, spec ProtectedPacketSpec, plaintext []byte, pnLen int, isLong bool, version uint32, maxSize, minPacketSize int) ([]byte, error) {
	plain := append([]byte(nil), plaintext...)
	if len(plain)+pnLen+key.aead.Overhead() < 20 {
		plain = appendPadding(plain, 20-(len(plain)+pnLen+key.aead.Overhead()))
	}
	for len(plain) <= maxSize {
		packet, err := buildProtectedPacketExact(key, spec, plain, pnLen, isLong, version)
		if err != nil {
			return nil, err
		}
		if len(packet) >= minPacketSize {
			if len(packet) > maxSize {
				return nil, ErrPacketSize
			}
			return packet, nil
		}
		pad := minPacketSize - len(packet)
		if isLong && pad > 1 && len(plain) < 64 {
			pad-- // Account for 1-byte -> 2-byte Length varint growth.
		}
		plain = appendPadding(plain, pad)
	}
	return nil, ErrPacketSize
}

func buildProtectedPacketExact(key *PacketKey, spec ProtectedPacketSpec, plaintext []byte, pnLen int, isLong bool, version uint32) ([]byte, error) {
	var prefix []byte
	var err error
	if isLong {
		prefix, err = appendLongHeaderPrefix(nil, spec, version, pnLen)
		if err != nil {
			return nil, err
		}
		bodyLength := uint64(pnLen + len(plaintext) + key.aead.Overhead())
		prefix, err = AppendVarint(prefix, bodyLength)
		if err != nil {
			return nil, err
		}
	} else {
		first := byte(0x40 | byte(pnLen-1))
		if spec.SpinBit {
			first |= 0x20
		}
		if spec.KeyPhase {
			first |= 0x04
		}
		prefix = append(prefix, first)
		prefix = append(prefix, spec.DestinationConnectionID...)
	}
	pnOffset := len(prefix)
	pnBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(pnBytes, uint32(spec.PacketNumber))
	header := make([]byte, 0, pnOffset+pnLen)
	header = append(header, prefix...)
	header = append(header, pnBytes[4-pnLen:]...)
	return key.Seal(header, pnOffset, spec.PacketNumber, plaintext)
}

func appendLongHeaderPrefix(dst []byte, spec ProtectedPacketSpec, version uint32, pnLen int) ([]byte, error) {
	if spec.Type != PacketInitial && spec.Type != PacketZeroRTT && spec.Type != PacketHandshake {
		return nil, ErrMalformedPacket
	}
	if spec.Type != PacketInitial && len(spec.Token) != 0 {
		return nil, ErrMalformedPacket
	}
	typeBits, err := longHeaderTypeBits(spec.Type, version)
	if err != nil {
		return nil, err
	}
	first := byte(0xc0 | typeBits<<4 | byte(pnLen-1))
	dst = append(dst, first, byte(version>>24), byte(version>>16), byte(version>>8), byte(version))
	dst = append(dst, byte(len(spec.DestinationConnectionID)))
	dst = append(dst, spec.DestinationConnectionID...)
	dst = append(dst, byte(len(spec.SourceConnectionID)))
	dst = append(dst, spec.SourceConnectionID...)
	if spec.Type == PacketInitial {
		dst, err = AppendVarint(dst, uint64(len(spec.Token)))
		if err != nil {
			return nil, err
		}
		dst = append(dst, spec.Token...)
	}
	return dst, nil
}

func longHeaderTypeBits(packetType PacketType, version uint32) (byte, error) {
	if version == Version1 {
		switch packetType {
		case PacketInitial:
			return 0, nil
		case PacketZeroRTT:
			return 1, nil
		case PacketHandshake:
			return 2, nil
		}
	} else if version == Version2 {
		switch packetType {
		case PacketInitial:
			return 1, nil
		case PacketZeroRTT:
			return 2, nil
		case PacketHandshake:
			return 3, nil
		}
	} else {
		return 0, ErrUnsupportedVersion
	}
	return 0, ErrMalformedPacket
}

func appendPadding(dst []byte, count int) []byte {
	if count <= 0 {
		return dst
	}
	return append(dst, make([]byte, count)...)
}
