package quic

import (
	"encoding/binary"
	"errors"
)

const (
	FramePadding            byte = 0x00
	FramePing               byte = 0x01
	FrameAck                byte = 0x02
	FrameAckECN             byte = 0x03
	FrameResetStream        byte = 0x04
	FrameStopSending        byte = 0x05
	FrameCrypto             byte = 0x06
	FrameNewToken           byte = 0x07
	FrameStream             byte = 0x08
	FrameMaxData            byte = 0x10
	FrameMaxStreamData      byte = 0x11
	FrameMaxStreamsBidi     byte = 0x12
	FrameMaxStreamsUni      byte = 0x13
	FrameDataBlocked        byte = 0x14
	FrameStreamDataBlocked  byte = 0x15
	FrameStreamsBlockedBidi byte = 0x16
	FrameStreamsBlockedUni  byte = 0x17
	FrameNewConnectionID    byte = 0x18
	FrameRetireConnectionID byte = 0x19
	FramePathChallenge      byte = 0x1a
	FramePathResponse       byte = 0x1b
	FrameConnectionClose    byte = 0x1c
	FrameApplicationClose   byte = 0x1d
	FrameHandshakeDone      byte = 0x1e
)

var ErrMalformedFrame = errors.New("quic: malformed frame")
var ErrUnknownFrame = errors.New("quic: unknown frame type")

type AckRange struct{ Smallest, Largest uint64 }

// Frame is a decoded QUIC frame. Data aliases the packet plaintext. ACK ranges
// are ordered from highest packet number to lowest.
type Frame struct {
	Type                          uint64
	StreamID, Offset, Length      uint64
	ErrorCode, FinalSize          uint64
	Maximum                       uint64
	Sequence, RetirePriorTo       uint64
	LargestAcknowledged, ACKDelay uint64
	Ranges                        []AckRange
	Data                          []byte
	Reason                        []byte
	Fin                           bool
	ECN                           [3]uint64
}

// ParseFrames walks decrypted packet payload and calls fn for each frame. A
// frame's data is a view into payload and must be copied if retained.
func ParseFrames(payload []byte, fn func(Frame) error) error {
	if fn == nil {
		return errors.New("quic: nil frame callback")
	}
	for len(payload) > 0 {
		typ, rest, err := ReadVarint(payload)
		if err != nil {
			return ErrMalformedFrame
		}
		payload = rest
		if typ == uint64(FramePadding) {
			for len(payload) > 0 && payload[0] == 0 {
				payload = payload[1:]
			}
			if err := fn(Frame{Type: typ}); err != nil {
				return err
			}
			continue
		}
		f := Frame{Type: typ}
		read := func(dst *uint64) bool { var e error; payload, e = consumeVarint(payload, dst); return e == nil }
		takeLen := func(n uint64) bool {
			if n > uint64(len(payload)) {
				return false
			}
			f.Data, payload = payload[:int(n)], payload[int(n):]
			return true
		}
		switch {
		case typ == uint64(FramePing), typ == uint64(FrameHandshakeDone):
		case typ == uint64(FrameAck) || typ == uint64(FrameAckECN):
			var count, first uint64
			if !read(&f.LargestAcknowledged) || !read(&f.ACKDelay) || !read(&count) || !read(&first) || first > f.LargestAcknowledged || count > uint64(len(payload)/2) {
				return ErrMalformedFrame
			}
			smallest := f.LargestAcknowledged - first
			f.Ranges = make([]AckRange, 1, int(count)+1)
			f.Ranges[0] = AckRange{Smallest: smallest, Largest: f.LargestAcknowledged}
			for i := uint64(0); i < count; i++ {
				var gap, rangeLen uint64
				if !read(&gap) || !read(&rangeLen) || smallest < 2 || gap > smallest-2 {
					return ErrMalformedFrame
				}
				largest := smallest - gap - 2
				if rangeLen > largest {
					return ErrMalformedFrame
				}
				smallest = largest - rangeLen
				f.Ranges = append(f.Ranges, AckRange{Smallest: smallest, Largest: largest})
			}
			if typ == uint64(FrameAckECN) {
				if !read(&f.ECN[0]) || !read(&f.ECN[1]) || !read(&f.ECN[2]) {
					return ErrMalformedFrame
				}
			}
		case typ == uint64(FrameResetStream):
			if !read(&f.StreamID) || !read(&f.ErrorCode) || !read(&f.FinalSize) {
				return ErrMalformedFrame
			}
		case typ == uint64(FrameStopSending):
			if !read(&f.StreamID) || !read(&f.ErrorCode) {
				return ErrMalformedFrame
			}
		case typ == uint64(FrameCrypto):
			if !read(&f.Offset) || !read(&f.Length) || !takeLen(f.Length) {
				return ErrMalformedFrame
			}
		case typ == uint64(FrameNewToken):
			if !read(&f.Length) || !takeLen(f.Length) {
				return ErrMalformedFrame
			}
		case typ >= uint64(FrameStream) && typ <= uint64(FrameStream)+7:
			f.Fin = typ&1 != 0
			if !read(&f.StreamID) {
				return ErrMalformedFrame
			}
			if typ&4 != 0 && !read(&f.Offset) {
				return ErrMalformedFrame
			}
			if typ&2 != 0 {
				if !read(&f.Length) || !takeLen(f.Length) {
					return ErrMalformedFrame
				}
			} else {
				f.Length = uint64(len(payload))
				f.Data, payload = payload, nil
			}
		case typ == uint64(FrameMaxData), typ == uint64(FrameDataBlocked), typ == uint64(FrameMaxStreamsBidi), typ == uint64(FrameMaxStreamsUni), typ == uint64(FrameStreamsBlockedBidi), typ == uint64(FrameStreamsBlockedUni):
			if !read(&f.Maximum) {
				return ErrMalformedFrame
			}
		case typ == uint64(FrameMaxStreamData), typ == uint64(FrameStreamDataBlocked):
			if !read(&f.StreamID) || !read(&f.Maximum) {
				return ErrMalformedFrame
			}
		case typ == uint64(FrameNewConnectionID):
			if !read(&f.Sequence) || !read(&f.RetirePriorTo) || f.RetirePriorTo > f.Sequence || len(payload) < 1 {
				return ErrMalformedFrame
			}
			n := int(payload[0])
			payload = payload[1:]
			if n < 1 || n > MaxConnectionIDLength || len(payload) < n+16 {
				return ErrMalformedFrame
			}
			f.Length = uint64(n)
			f.Data, payload = payload[:n+16], payload[n+16:]
		case typ == uint64(FrameRetireConnectionID):
			if !read(&f.Sequence) {
				return ErrMalformedFrame
			}
		case typ == uint64(FramePathChallenge), typ == uint64(FramePathResponse):
			if len(payload) < 8 {
				return ErrMalformedFrame
			}
			f.Data, payload = payload[:8], payload[8:]
		case typ == uint64(FrameConnectionClose):
			var frameType uint64
			if !read(&f.ErrorCode) || !read(&frameType) || !read(&f.Length) || !takeLen(f.Length) {
				return ErrMalformedFrame
			}
			f.Offset = frameType
			f.Reason = f.Data
		case typ == uint64(FrameApplicationClose):
			if !read(&f.ErrorCode) || !read(&f.Length) || !takeLen(f.Length) {
				return ErrMalformedFrame
			}
			f.Reason = f.Data
		default:
			return ErrUnknownFrame
		}
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}

func AppendFrameVarints(dst []byte, frameType uint64, values ...uint64) ([]byte, error) {
	var err error
	dst, err = AppendVarint(dst, frameType)
	if err != nil {
		return dst, err
	}
	for _, value := range values {
		dst, err = AppendVarint(dst, value)
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func AppendCryptoFrame(dst []byte, offset uint64, data []byte) ([]byte, error) {
	var err error
	dst, err = AppendVarint(dst, uint64(FrameCrypto))
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, offset)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, uint64(len(data)))
	if err != nil {
		return dst, err
	}
	return append(dst, data...), nil
}

func AppendStreamFrame(dst []byte, streamID, offset uint64, fin bool, data []byte) ([]byte, error) {
	if streamID > MaxVarint || offset > MaxVarint || uint64(len(data)) > MaxVarint-offset {
		return dst, ErrMalformedFrame
	}
	typ := uint64(FrameStream | 0x02 | 0x04)
	if fin {
		typ |= 0x01
	}
	var err error
	dst, err = AppendVarint(dst, typ)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, streamID)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, offset)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, uint64(len(data)))
	if err != nil {
		return dst, err
	}
	return append(dst, data...), nil
}

func AppendPathFrame(dst []byte, frameType byte, data [8]byte) ([]byte, error) {
	if frameType != FramePathChallenge && frameType != FramePathResponse {
		return dst, ErrMalformedFrame
	}
	dst, err := AppendVarint(dst, uint64(frameType))
	if err != nil {
		return dst, err
	}
	return append(dst, data[:]...), nil
}

func AppendConnectionClose(dst []byte, application bool, code, frameType uint64, reason []byte) ([]byte, error) {
	typ := uint64(FrameConnectionClose)
	if application {
		typ = uint64(FrameApplicationClose)
	}
	var err error
	dst, err = AppendVarint(dst, typ)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, code)
	if err != nil {
		return dst, err
	}
	if !application {
		dst, err = AppendVarint(dst, frameType)
		if err != nil {
			return dst, err
		}
	}
	dst, err = AppendVarint(dst, uint64(len(reason)))
	if err != nil {
		return dst, err
	}
	return append(dst, reason...), nil
}

func AppendUint32(dst []byte, value uint32) []byte { return binary.BigEndian.AppendUint32(dst, value) }

// AppendNewTokenFrame encodes a NEW_TOKEN frame (RFC 9000 §19.7).
func AppendNewTokenFrame(dst, token []byte) ([]byte, error) {
	if len(token) == 0 {
		return dst, ErrMalformedFrame
	}
	var err error
	if dst, err = AppendVarint(dst, uint64(FrameNewToken)); err != nil {
		return dst, err
	}
	if dst, err = AppendVarint(dst, uint64(len(token))); err != nil {
		return dst, err
	}
	return append(dst, token...), nil
}

// AppendNewConnectionIDFrame encodes a NEW_CONNECTION_ID frame (RFC 9000 §19.15).
func AppendNewConnectionIDFrame(dst []byte, sequence, retirePriorTo uint64, cid, resetToken []byte) ([]byte, error) {
	if retirePriorTo > sequence || len(cid) == 0 || len(cid) > MaxConnectionIDLength || len(resetToken) != 16 {
		return dst, ErrMalformedFrame
	}
	var err error
	if dst, err = AppendVarint(dst, uint64(FrameNewConnectionID)); err != nil {
		return dst, err
	}
	if dst, err = AppendVarint(dst, sequence); err != nil {
		return dst, err
	}
	if dst, err = AppendVarint(dst, retirePriorTo); err != nil {
		return dst, err
	}
	dst = append(dst, byte(len(cid)))
	dst = append(dst, cid...)
	dst = append(dst, resetToken...)
	return dst, nil
}
