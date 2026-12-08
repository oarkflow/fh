package quic

import (
	"bytes"
	"errors"
	"fmt"
	"time"
)

var (
	ErrPacketFrameHandlerRequired = errors.New("quic: packet frame handler is required")
	ErrAuthenticatedPacket        = errors.New("quic: authenticated packet contains a protocol error")
)

func authenticatedPacketError(err error) error {
	return fmt.Errorf("%w: %w", ErrAuthenticatedPacket, err)
}

type PacketKeyProvider func(PacketHeader) (*PacketKey, PacketNumberSpaceKind)

// PacketFrameHandler receives a completely parsed packet so malformed later
// frames cannot leave partially applied stream or connection state. The frame
// slice and payload aliases are valid only during the callback; copy anything
// that must be retained. PacketProcessor reuses a bounded frame buffer between
// callbacks.
type PacketFrameHandler func(OpenedPacket, []Frame) error

const maxReusablePacketFrames = 64
const maxReusableDatagramPackets = 8

type DatagramResult struct {
	AuthenticatedPackets int
	AckElicitingPackets  int
	AuthenticatedTypes   []PacketType
	SkippedWithoutKey    int
	DiscardedPackets     int
	Duplicates           int
	TooOld               int
	Unprotected          []PacketHeader
}

// PacketProcessor handles the packet boundary, decryption, duplicate check,
// and syntax-validation stages of the receive path for one connection. It is
// confined to that connection's event loop; frame application belongs to the
// connection layer above it.
type PacketProcessor struct {
	DestinationCIDLength int
	AlternateShortKey    func(PacketHeader) *PacketKey
	spaces               [3]*PacketNumberSpace
	headerScratch        []PacketHeader
	frameScratch         []Frame
}

func NewPacketProcessor(destinationCIDLength int) (*PacketProcessor, error) {
	if destinationCIDLength < 0 || destinationCIDLength > MaxConnectionIDLength {
		return nil, ErrMalformedPacket
	}
	return &PacketProcessor{
		DestinationCIDLength: destinationCIDLength,
		headerScratch:        make([]PacketHeader, 0, 2),
		frameScratch:         make([]Frame, 0, 8),
	}, nil
}

func (p *PacketProcessor) PacketNumberSpace(kind PacketNumberSpaceKind) *PacketNumberSpace {
	if p == nil || kind > PacketNumberSpaceApplication {
		return nil
	}
	space := p.spaces[kind]
	if space == nil {
		space = NewPacketNumberSpace(kind)
		p.spaces[kind] = space
	}
	return space
}

// ProcessDatagram processes all complete packets in datagram. Missing keys
// cause those packets to be skipped while later coalesced packets are still
// considered. Retry and Version Negotiation packets are returned to the
// handshake layer because they have no packet-protection key.
func (p *PacketProcessor) ProcessDatagram(datagram []byte, receivedAt time.Time, keyFor PacketKeyProvider, handle PacketFrameHandler) (DatagramResult, error) {
	return p.ProcessDatagramWithBuffers(datagram, receivedAt, keyFor, handle, DatagramResult{})
}

// ProcessDatagramWithBuffers reuses caller-owned result slices while processing
// a datagram. Supplied slices are cleared before use and must not be shared
// concurrently. The returned slices remain valid until the caller reuses them.
func (p *PacketProcessor) ProcessDatagramWithBuffers(datagram []byte, receivedAt time.Time, keyFor PacketKeyProvider, handle PacketFrameHandler, resultBuffer DatagramResult) (DatagramResult, error) {
	result := resultBuffer
	result.AuthenticatedPackets = 0
	result.AckElicitingPackets = 0
	result.SkippedWithoutKey = 0
	result.DiscardedPackets = 0
	result.Duplicates = 0
	result.TooOld = 0
	if cap(result.AuthenticatedTypes) != 0 {
		clear(result.AuthenticatedTypes[:cap(result.AuthenticatedTypes)])
		result.AuthenticatedTypes = result.AuthenticatedTypes[:0]
	}
	if cap(result.Unprotected) != 0 {
		clear(result.Unprotected[:cap(result.Unprotected)])
		result.Unprotected = result.Unprotected[:0]
	}
	if p == nil || len(datagram) == 0 || keyFor == nil {
		return result, ErrMalformedPacket
	}
	if handle == nil {
		return result, ErrPacketFrameHandlerRequired
	}
	previousHeaders := p.headerScratch
	headers, err := parseDatagramInto(datagram, p.DestinationCIDLength, previousHeaders)
	if err != nil {
		p.releaseHeaderScratch(headers, previousHeaders)
		return result, err
	}
	defer p.releaseHeaderScratch(headers, previousHeaders)
	var firstDCID []byte
	for index, header := range headers {
		if index == 0 {
			firstDCID = header.DestinationConnectionID
		} else if !bytes.Equal(firstDCID, header.DestinationConnectionID) {
			// RFC 9000 recommends ignoring later coalesced packets that target a
			// different connection ID from the datagram's first packet.
			continue
		}
		if header.Type == PacketRetry || header.Type == PacketVersionNegotiation {
			result.Unprotected = append(result.Unprotected, header)
			continue
		}
		key, kind := keyFor(header)
		if key == nil {
			result.SkippedWithoutKey++
			continue
		}
		if kind > PacketNumberSpaceApplication {
			return result, ErrMalformedPacket
		}
		space := p.PacketNumberSpace(kind)
		largest, hasLargest := space.LargestReceived()
		opened, err := key.OpenPacket(datagram, header, largest, hasLargest)
		if err != nil && errors.Is(err, ErrPacketProtection) && header.Type == PacketShortHeader && p.AlternateShortKey != nil {
			if altKey := p.AlternateShortKey(header); altKey != nil {
				opened, err = altKey.OpenPacket(datagram, header, largest, hasLargest)
			}
		}
		if err != nil {
			if errors.Is(err, ErrMalformedPacket) || errors.Is(err, ErrPacketProtection) {
				// A packet with no complete header-protection sample or a failed
				// AEAD check is discarded. Continue through coalesced packets.
				result.DiscardedPackets++
				continue
			}
			if errors.Is(err, ErrPacketHeaderViolation) {
				return result, authenticatedPacketError(err)
			}
			return result, err
		}
		disposition := space.Check(opened.PacketNumber)
		switch disposition {
		case PacketDuplicate:
			// Do not reapply frames, but refresh ACK scheduling for duplicate
			// packets that originally carried ack-eliciting frames.
			space.Record(opened.PacketNumber, false, receivedAt)
			result.Duplicates++
			continue
		case PacketTooOld:
			result.TooOld++
			continue
		case PacketAccepted:
		case PacketNumberInvalid:
			return result, authenticatedPacketError(ErrMalformedPacket)
		default:
			return result, authenticatedPacketError(ErrMalformedPacket)
		}
		scratch := p.frameScratch
		frames := scratch[:0]
		if len(opened.Payload) == 0 {
			return result, authenticatedPacketError(ErrMalformedFrame)
		}
		if err := ParseFrames(opened.Payload, func(frame Frame) error {
			frames = append(frames, frame)
			return nil
		}); err != nil {
			p.releaseFrameScratch(frames, scratch)
			return result, authenticatedPacketError(err)
		}
		ackEliciting := false
		for _, frame := range frames {
			if frame.Type != uint64(FramePadding) && frame.Type != uint64(FrameAck) &&
				frame.Type != uint64(FrameAckECN) && frame.Type != uint64(FrameConnectionClose) &&
				frame.Type != uint64(FrameApplicationClose) {
				ackEliciting = true
				break
			}
		}
		if err := handle(opened, frames); err != nil {
			p.releaseFrameScratch(frames, scratch)
			return result, authenticatedPacketError(err)
		}
		p.releaseFrameScratch(frames, scratch)
		if disposition := space.Record(opened.PacketNumber, ackEliciting, receivedAt); disposition != PacketAccepted {
			return result, ErrMalformedPacket
		}
		result.AuthenticatedPackets++
		if ackEliciting {
			result.AckElicitingPackets++
		}
		result.AuthenticatedTypes = append(result.AuthenticatedTypes, opened.Header.Type)
	}
	return result, nil
}

func (p *PacketProcessor) releaseFrameScratch(frames, previous []Frame) {
	clear(frames)
	if cap(frames) <= maxReusablePacketFrames {
		p.frameScratch = frames[:0]
		return
	}
	p.frameScratch = previous[:0]
}

func (p *PacketProcessor) releaseHeaderScratch(headers, previous []PacketHeader) {
	clear(headers)
	if cap(headers) <= maxReusableDatagramPackets {
		p.headerScratch = headers[:0]
		return
	}
	p.headerScratch = previous[:0]
}
