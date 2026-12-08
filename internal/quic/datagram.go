package quic

import "errors"

var (
	ErrPacketBoundary        = errors.New("quic: invalid packet boundary")
	ErrPacketHeaderViolation = errors.New("quic: authenticated packet has invalid header bits")
)

// OpenedPacket is one authenticated, decrypted QUIC packet. Header and
// HeaderBytes describe the unprotected header; Payload contains plaintext and
// remains owned by the returned value.
type OpenedPacket struct {
	Header       PacketHeader
	HeaderBytes  []byte
	PacketNumber uint64
	Payload      []byte
}

// ParseDatagram returns packet boundaries for a UDP datagram. Long-header
// packets can be coalesced; a short-header packet, when present, consumes the
// remainder because its length is not encoded in the header.
func ParseDatagram(datagram []byte, destinationCIDLength int) ([]PacketHeader, error) {
	packets, err := parseDatagramInto(datagram, destinationCIDLength, nil)
	if err != nil {
		return nil, err
	}
	return packets, nil
}

func parseDatagramInto(datagram []byte, destinationCIDLength int, packets []PacketHeader) ([]PacketHeader, error) {
	if packets == nil {
		packets = make([]PacketHeader, 0, 2)
	} else {
		packets = packets[:0]
	}
	if len(datagram) == 0 {
		return packets, ErrMalformedPacket
	}
	for offset := 0; offset < len(datagram); {
		remaining := datagram[offset:]
		var header PacketHeader
		var err error
		if remaining[0]&0x80 == 0 {
			header, err = ParseShortPacketHeader(remaining, destinationCIDLength)
			if err != nil {
				return packets, err
			}
			header.PacketStart = offset
			header.PacketNumberOffset += offset
			header.PayloadOffset += offset
			packets = append(packets, header)
			return packets, nil
		}
		header, err = ParsePacketHeader(remaining)
		if err != nil {
			return packets, err
		}
		if header.PacketLength <= 0 || header.PacketLength > len(remaining) {
			return packets, ErrPacketBoundary
		}
		header.PacketStart = offset
		header.PacketNumberOffset += offset
		header.PayloadOffset += offset
		packets = append(packets, header)
		if header.Type == PacketRetry || header.Type == PacketVersionNegotiation {
			if header.PacketLength != len(remaining) {
				return packets, ErrPacketBoundary
			}
			return packets, nil
		}
		offset += header.PacketLength
	}
	return packets, nil
}

// OpenPacket removes header protection, reconstructs the packet number, and
// authenticates/decrypts one packet from a possibly coalesced datagram.
func (k *PacketKey) OpenPacket(datagram []byte, header PacketHeader, largestPacketNumber uint64, hasLargest bool) (OpenedPacket, error) {
	var opened OpenedPacket
	if k == nil || header.Type == PacketRetry || header.Type == PacketVersionNegotiation ||
		header.PacketStart < 0 || header.PacketLength <= 0 ||
		header.PacketStart > len(datagram)-header.PacketLength {
		return opened, ErrMalformedPacket
	}
	if header.Type != PacketShortHeader && header.Version != k.version {
		return opened, ErrUnsupportedVersion
	}
	packet := datagram[header.PacketStart : header.PacketStart+header.PacketLength]
	pnOffset := header.PacketNumberOffset - header.PacketStart
	if pnOffset < 1 || pnOffset >= len(packet) {
		return opened, ErrMalformedPacket
	}
	clearHeader, packetNumber, payload, err := k.Open(packet, pnOffset, largestPacketNumber, hasLargest)
	if err != nil {
		return opened, err
	}
	first := clearHeader[0]
	if first&0x40 == 0 {
		return opened, ErrPacketHeaderViolation
	}
	if header.Type == PacketShortHeader {
		if first&0x18 != 0 {
			return opened, ErrPacketHeaderViolation
		}
	} else if first&0x80 == 0 || first&0x0c != 0 {
		return opened, ErrPacketHeaderViolation
	}
	header.FirstByte = first
	header.PacketNumberLength = len(clearHeader) - pnOffset
	header.PayloadOffset = header.PacketStart + len(clearHeader)
	header.PayloadLength = len(payload)
	opened = OpenedPacket{
		Header:       header,
		HeaderBytes:  clearHeader,
		PacketNumber: packetNumber,
		Payload:      payload,
	}
	return opened, nil
}
