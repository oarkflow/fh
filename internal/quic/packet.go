package quic

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
)

const (
	Version1              uint32 = 0x00000001
	Version2              uint32 = 0x6b3343cf
	MaxConnectionIDLength        = 20
)

var (
	ErrMalformedPacket    = errors.New("quic: malformed packet")
	ErrUnsupportedVersion = errors.New("quic: unsupported version")
)

type PacketType uint8

const (
	PacketInitial PacketType = iota
	PacketZeroRTT
	PacketHandshake
	PacketRetry
	PacketVersionNegotiation
	PacketShortHeader
)

// PacketHeader describes a parsed QUIC packet header. All byte slices alias
// the datagram supplied to ParsePacketHeader and remain valid while it does.
type PacketHeader struct {
	Type                    PacketType
	Version                 uint32
	PacketStart             int
	DestinationConnectionID []byte
	SourceConnectionID      []byte
	Token                   []byte
	PacketNumberLength      int
	PacketNumberOffset      int
	PayloadOffset           int
	PayloadLength           int
	PacketLength            int
	RetryIntegrityTag       []byte
	SupportedVersions       []uint32
	FirstByte               byte
	LongHeader              bool
}

// ParsePacketHeader parses the header of a single long-header QUIC packet.
// Short headers require connection state to know the destination CID length
// and are parsed by ParseShortPacketHeader.
func ParsePacketHeader(datagram []byte) (PacketHeader, error) {
	var h PacketHeader
	if len(datagram) < 7 || datagram[0]&0x80 == 0 {
		return h, ErrMalformedPacket
	}
	h.FirstByte, h.LongHeader = datagram[0], true
	h.Version = binary.BigEndian.Uint32(datagram[1:5])
	p := 5
	readCID := func() ([]byte, bool) {
		if p >= len(datagram) {
			return nil, false
		}
		n := int(datagram[p])
		p++
		if n > MaxConnectionIDLength || len(datagram)-p < n {
			return nil, false
		}
		cid := datagram[p : p+n]
		p += n
		return cid, true
	}
	var ok bool
	if h.DestinationConnectionID, ok = readCID(); !ok {
		return PacketHeader{}, ErrMalformedPacket
	}
	if h.SourceConnectionID, ok = readCID(); !ok {
		return PacketHeader{}, ErrMalformedPacket
	}
	if h.Version == 0 {
		h.Type = PacketVersionNegotiation
		if len(datagram)-p == 0 || (len(datagram)-p)%4 != 0 {
			return PacketHeader{}, ErrMalformedPacket
		}
		h.SupportedVersions = make([]uint32, 0, (len(datagram)-p)/4)
		for p < len(datagram) {
			h.SupportedVersions = append(h.SupportedVersions, binary.BigEndian.Uint32(datagram[p:p+4]))
			p += 4
		}
		h.PayloadOffset = p
		h.PacketLength = len(datagram)
		return h, nil
	}
	if h.Version != Version1 && h.Version != Version2 {
		return h, ErrUnsupportedVersion
	}
	typeBits := (datagram[0] >> 4) & 0x03
	if h.Version == Version1 {
		h.Type = PacketType(typeBits)
	} else {
		// RFC 9369 reverses the Initial and Retry type values for QUIC v2.
		switch typeBits {
		case 0:
			h.Type = PacketRetry
		case 1:
			h.Type = PacketInitial
		case 2:
			h.Type = PacketZeroRTT
		case 3:
			h.Type = PacketHandshake
		}
	}
	if h.Type == PacketRetry {
		if len(datagram)-p < 16 {
			return PacketHeader{}, ErrMalformedPacket
		}
		h.RetryIntegrityTag = datagram[len(datagram)-16:]
		h.PayloadOffset = p
		h.PayloadLength = len(datagram) - p - 16
		h.PacketLength = len(datagram)
		return h, nil
	}
	if h.Type == PacketInitial {
		tokenLen, rest, err := ReadVarint(datagram[p:])
		if err != nil || tokenLen > uint64(len(rest)) {
			return PacketHeader{}, ErrMalformedPacket
		}
		consumed := len(datagram[p:]) - len(rest)
		p += consumed
		h.Token = datagram[p : p+int(tokenLen)]
		p += int(tokenLen)
	}
	length, rest, err := ReadVarint(datagram[p:])
	if err != nil {
		return PacketHeader{}, ErrMalformedPacket
	}
	p = len(datagram) - len(rest)
	h.PacketNumberOffset = p
	// Packet-number length bits are header protected. Do not inspect them until
	// PacketKey.Open removes header protection.
	if length == 0 || length > uint64(len(datagram)-p) {
		return PacketHeader{}, ErrMalformedPacket
	}
	h.PayloadOffset = p
	h.PayloadLength = int(length)
	h.PacketLength = p + int(length)
	return h, nil
}

// AppendVersionNegotiationPacket appends a server Version Negotiation packet.
// Connection IDs are supplied in wire order (destination, then source); callers
// should pass the peer's source CID and the received destination CID,
// respectively. The packet's unused first-byte bits are randomized.
func AppendVersionNegotiationPacket(dst, destinationCID, sourceCID []byte, versions ...uint32) ([]byte, error) {
	if len(destinationCID) > MaxConnectionIDLength || len(sourceCID) > MaxConnectionIDLength || len(versions) == 0 {
		return dst, ErrMalformedPacket
	}
	for _, version := range versions {
		if version == 0 {
			return dst, ErrMalformedPacket
		}
	}
	var first [1]byte
	if _, err := rand.Read(first[:]); err != nil {
		return dst, err
	}
	dst = append(dst, first[0]|0xc0) // Long-header form and the recommended fixed-bit appearance.
	dst = binary.BigEndian.AppendUint32(dst, 0)
	dst = append(dst, byte(len(destinationCID)))
	dst = append(dst, destinationCID...)
	dst = append(dst, byte(len(sourceCID)))
	dst = append(dst, sourceCID...)
	for _, version := range versions {
		dst = binary.BigEndian.AppendUint32(dst, version)
	}
	return dst, nil
}

// AppendRetryPacket appends an RFC 9000/9369 Retry packet and its integrity
// tag. originalDestinationCID is the destination CID from the client's first
// Initial packet; destinationCID and sourceCID are the Retry header CIDs.
func AppendRetryPacket(dst []byte, version uint32, destinationCID, sourceCID, originalDestinationCID, token []byte) ([]byte, error) {
	if (version != Version1 && version != Version2) || len(destinationCID) > MaxConnectionIDLength ||
		len(sourceCID) > MaxConnectionIDLength || len(originalDestinationCID) > MaxConnectionIDLength ||
		len(token) == 0 || bytes.Equal(sourceCID, originalDestinationCID) {
		return dst, ErrMalformedPacket
	}
	var key, nonce []byte
	packetType := byte(0x30)
	if version == Version1 {
		key = []byte{0xbe, 0x0c, 0x69, 0x0b, 0x9f, 0x66, 0x57, 0x5a, 0x1d, 0x76, 0x6b, 0x54, 0xe3, 0x68, 0xc8, 0x4e}
		nonce = []byte{0x46, 0x15, 0x99, 0xd3, 0x5d, 0x63, 0x2b, 0xf2, 0x23, 0x98, 0x25, 0xbb}
	} else {
		packetType = 0
		key = []byte{0x8f, 0xb4, 0xb0, 0x1b, 0x56, 0xac, 0x48, 0xe2, 0x60, 0xfb, 0xcb, 0xce, 0xad, 0x7c, 0xcc, 0x92}
		nonce = []byte{0xd8, 0x69, 0x69, 0xbc, 0x2d, 0x7c, 0x6d, 0x99, 0x90, 0xef, 0xb0, 0x4a}
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return dst, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return dst, err
	}
	var first [1]byte
	if _, err := rand.Read(first[:]); err != nil {
		return dst, err
	}
	packet := make([]byte, 0, 7+len(destinationCID)+len(sourceCID)+len(token)+aead.Overhead())
	packet = append(packet, 0xc0|packetType|first[0]&0x0f)
	packet = binary.BigEndian.AppendUint32(packet, version)
	packet = append(packet, byte(len(destinationCID)))
	packet = append(packet, destinationCID...)
	packet = append(packet, byte(len(sourceCID)))
	packet = append(packet, sourceCID...)
	packet = append(packet, token...)
	pseudo := make([]byte, 1+len(originalDestinationCID), 1+len(originalDestinationCID)+len(packet))
	pseudo[0] = byte(len(originalDestinationCID))
	pseudo = append(pseudo, originalDestinationCID...)
	pseudo = append(pseudo, packet...)
	tag := aead.Seal(nil, nonce, nil, pseudo)
	dst = append(dst, packet...)
	dst = append(dst, tag...)
	return dst, nil
}

// ValidateRetryIntegrity checks a Retry packet before a client changes its
// Initial keys or connection IDs. retryWithoutTag is the complete Retry packet
// with its trailing 16-byte integrity tag removed.
func ValidateRetryIntegrity(version uint32, originalDestinationCID, retryWithoutTag, tag []byte) bool {
	if len(originalDestinationCID) > MaxConnectionIDLength || len(tag) != 16 ||
		(version != Version1 && version != Version2) {
		return false
	}
	var key, nonce []byte
	if version == Version1 {
		key = []byte{0xbe, 0x0c, 0x69, 0x0b, 0x9f, 0x66, 0x57, 0x5a, 0x1d, 0x76, 0x6b, 0x54, 0xe3, 0x68, 0xc8, 0x4e}
		nonce = []byte{0x46, 0x15, 0x99, 0xd3, 0x5d, 0x63, 0x2b, 0xf2, 0x23, 0x98, 0x25, 0xbb}
	} else {
		key = []byte{0x8f, 0xb4, 0xb0, 0x1b, 0x56, 0xac, 0x48, 0xe2, 0x60, 0xfb, 0xcb, 0xce, 0xad, 0x7c, 0xcc, 0x92}
		nonce = []byte{0xd8, 0x69, 0x69, 0xbc, 0x2d, 0x7c, 0x6d, 0x99, 0x90, 0xef, 0xb0, 0x4a}
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return false
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return false
	}
	pseudo := make([]byte, 1+len(originalDestinationCID), 1+len(originalDestinationCID)+len(retryWithoutTag))
	pseudo[0] = byte(len(originalDestinationCID))
	pseudo = append(pseudo, originalDestinationCID...)
	pseudo = append(pseudo, retryWithoutTag...)
	plain, err := aead.Open(nil, nonce, tag, pseudo)
	return err == nil && len(plain) == 0
}

// ParseShortPacketHeader parses a short header using the connection's known
// destination CID length. Packet-number protection is removed later, so the
// packet-number length encoded in the first byte is not yet trustworthy.
func ParseShortPacketHeader(datagram []byte, destinationCIDLength int) (PacketHeader, error) {
	var h PacketHeader
	if destinationCIDLength < 0 || destinationCIDLength > MaxConnectionIDLength || len(datagram) < 1+destinationCIDLength+1 || datagram[0]&0x80 != 0 {
		return h, ErrMalformedPacket
	}
	h.Type = PacketShortHeader
	h.FirstByte = datagram[0]
	h.DestinationConnectionID = datagram[1 : 1+destinationCIDLength]
	h.PacketNumberOffset = 1 + destinationCIDLength
	h.PayloadOffset = h.PacketNumberOffset
	h.PayloadLength = len(datagram) - h.PacketNumberOffset
	h.PacketLength = len(datagram)
	return h, nil
}
