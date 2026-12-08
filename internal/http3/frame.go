// Package http3 contains fh's HTTP/3 wire protocol implementation.
package http3

import (
	"errors"
	"fmt"
	"sort"

	"github.com/oarkflow/fh/internal/quic"
)

const (
	FrameData                  uint64 = 0x00
	FrameHeaders               uint64 = 0x01
	FrameCancelPush            uint64 = 0x03
	FrameSettings              uint64 = 0x04
	FramePushPromise           uint64 = 0x05
	FrameGoAway                uint64 = 0x07
	FrameMaxPushID             uint64 = 0x0d
	FramePriorityUpdateRequest uint64 = 0xf0700
	FramePriorityUpdatePush    uint64 = 0xf0701
)

const (
	StreamControl      uint64 = 0x00
	StreamPush         uint64 = 0x01
	StreamQPACKEncoder uint64 = 0x02
	StreamQPACKDecoder uint64 = 0x03
)

const (
	ErrorNoError              uint64 = 0x100
	ErrorGeneralProtocol      uint64 = 0x101
	ErrorInternal             uint64 = 0x102
	ErrorStreamCreation       uint64 = 0x103
	ErrorClosedCriticalStream uint64 = 0x104
	ErrorFrameUnexpected      uint64 = 0x105
	ErrorFrame                uint64 = 0x106
	ErrorExcessiveLoad        uint64 = 0x107
	ErrorID                   uint64 = 0x108
	ErrorSettings             uint64 = 0x109
	ErrorMissingSettings      uint64 = 0x10a
	ErrorRequestRejected      uint64 = 0x10b
	ErrorRequestCancelled     uint64 = 0x10c
	ErrorRequestIncomplete    uint64 = 0x10d
	ErrorMessage              uint64 = 0x10e
	ErrorConnect              uint64 = 0x10f
	ErrorVersionFallback      uint64 = 0x110
	ErrorQPACKDecompression   uint64 = 0x200
	ErrorQPACKEncoderStream   uint64 = 0x201
	ErrorQPACKDecoderStream   uint64 = 0x202
)

var (
	ErrMalformedFrame   = errors.New("http3: malformed frame")
	ErrFrameTooLarge    = errors.New("http3: frame exceeds configured limit")
	ErrFrameLimit       = errors.New("http3: frame exceeds local processing limit")
	ErrUnexpectedFrame  = errors.New("http3: frame is not permitted in this context")
	ErrDuplicateSetting = errors.New("http3: duplicate setting identifier")
	ErrReservedSetting  = errors.New("http3: reserved setting identifier")
)

func frameLimitError() error {
	// Preserve ErrFrameTooLarge for callers that already classify size-limit
	// failures, while distinguishing frame buffering limits from field-section
	// limits so endpoints can use H3_EXCESSIVE_LOAD for the former.
	return fmt.Errorf("%w: %w", ErrFrameLimit, ErrFrameTooLarge)
}

const maxRetainedFrameDecoderBuffer = 64 << 10

type Frame struct {
	Type    uint64
	Length  uint64
	Payload []byte
}

type FrameDecoder struct {
	buffer   []byte
	maxFrame uint64
}

func NewFrameDecoder(maxFrame uint64) *FrameDecoder {
	if maxFrame == 0 {
		maxFrame = 1 << 20
	}
	maxInt := uint64(int(^uint(0) >> 1))
	if maxFrame > maxInt-16 {
		maxFrame = maxInt - 16
	}
	return &FrameDecoder{maxFrame: maxFrame}
}

// Feed accepts arbitrary stream fragments. A parsed frame is valid only for
// the duration of the callback because its payload aliases decoder storage.
func (d *FrameDecoder) Feed(chunk []byte, fn func(Frame) error) error {
	if d == nil || fn == nil {
		return errors.New("http3: invalid frame decoder")
	}
	maxBuffered := int(d.maxFrame + 16)
	for len(chunk) > 0 {
		room := maxBuffered - len(d.buffer)
		if room == 0 {
			consumed, err := d.decodeBuffered(fn)
			d.compact(consumed)
			if err != nil {
				return err
			}
			if consumed == 0 {
				return frameLimitError()
			}
			room = maxBuffered - len(d.buffer)
		}
		n := len(chunk)
		if n > room {
			n = room
		}
		d.buffer = append(d.buffer, chunk[:n]...)
		chunk = chunk[n:]
		consumed, err := d.decodeBuffered(fn)
		d.compact(consumed)
		if err != nil {
			return err
		}
	}
	// An empty Feed is useful after a caller's own buffering step, and also
	// keeps the decoder's behavior consistent if complete data is already held.
	consumed, err := d.decodeBuffered(fn)
	d.compact(consumed)
	return err
}

func (d *FrameDecoder) decodeBuffered(fn func(Frame) error) (int, error) {
	consumed := 0
	for consumed < len(d.buffer) {
		typeValue, body, complete, err := readStreamVarint(d.buffer[consumed:])
		if err != nil {
			return consumed, err
		}
		if !complete {
			break
		}
		length, payload, complete, err := readStreamVarint(body)
		if err != nil {
			return consumed, err
		}
		if !complete {
			break
		}
		if length > d.maxFrame {
			return consumed, frameLimitError()
		}
		if length > uint64(len(payload)) {
			break
		}
		n := int(length)
		frame := Frame{Type: typeValue, Length: length, Payload: payload[:n]}
		if err := fn(frame); err != nil {
			return consumed, err
		}
		consumed = len(d.buffer) - len(payload[n:])
	}
	return consumed, nil
}

func (d *FrameDecoder) compact(consumed int) {
	if consumed <= 0 {
		return
	}
	remaining := len(d.buffer) - consumed
	if remaining == 0 {
		if cap(d.buffer) > maxRetainedFrameDecoderBuffer {
			d.buffer = nil
		} else {
			d.buffer = d.buffer[:0]
		}
		return
	}
	copy(d.buffer, d.buffer[consumed:])
	d.buffer = d.buffer[:remaining]
	if cap(d.buffer)-len(d.buffer) > maxRetainedFrameDecoderBuffer {
		d.buffer = append([]byte(nil), d.buffer...)
	}
}

func (d *FrameDecoder) Finish() error {
	if d != nil && len(d.buffer) != 0 {
		return ErrMalformedFrame
	}
	return nil
}

func readStreamVarint(src []byte) (uint64, []byte, bool, error) {
	if len(src) == 0 {
		return 0, src, false, nil
	}
	n := 1 << (src[0] >> 6)
	if len(src) < n {
		return 0, src, false, nil
	}
	v, rest, err := quic.ReadVarint(src)
	if err != nil {
		return 0, src, false, ErrMalformedFrame
	}
	return v, rest, true, nil
}

// ParseFrames parses HTTP/3's type/length/payload framing. Payload aliases src.
// maxFrame bounds individual payloads before they are exposed to callers.
func ParseFrames(src []byte, maxFrame uint64, fn func(Frame) error) error {
	if fn == nil {
		return errors.New("http3: nil frame callback")
	}
	for len(src) > 0 {
		typ, rest, err := quic.ReadVarint(src)
		if err != nil {
			return ErrMalformedFrame
		}
		length, body, err := quic.ReadVarint(rest)
		if err != nil || length > uint64(len(body)) {
			return ErrMalformedFrame
		}
		if maxFrame > 0 && length > maxFrame {
			return frameLimitError()
		}
		n := int(length)
		if err := fn(Frame{Type: typ, Length: length, Payload: body[:n]}); err != nil {
			return err
		}
		src = body[n:]
	}
	return nil
}

func AppendFrame(dst []byte, typ uint64, payload []byte) ([]byte, error) {
	var err error
	dst, err = quic.AppendVarint(dst, typ)
	if err != nil {
		return dst, err
	}
	dst, err = quic.AppendVarint(dst, uint64(len(payload)))
	if err != nil {
		return dst, err
	}
	return append(dst, payload...), nil
}

// Settings contains the RFC 9114 settings that affect HTTP/3's state and
// resource limits. Unknown extension settings are retained for callers.
type Settings struct {
	QPACKMaxTableCapacity uint64
	MaxFieldSectionSize   uint64
	QPACKBlockedStreams   uint64
	EnableConnectProtocol bool
	H3Datagram            bool
	Other                 map[uint64]uint64
}

const (
	SettingQPACKMaxTableCapacity uint64 = 0x01
	SettingMaxConcurrentStreams  uint64 = 0x03 // reserved by RFC 9114; listed for rejection
	SettingInitialWindowSize     uint64 = 0x04 // reserved by RFC 9114; listed for rejection
	SettingMaxFrameSize          uint64 = 0x05 // reserved by RFC 9114; listed for rejection
	SettingMaxFieldSectionSize   uint64 = 0x06
	SettingQPACKBlockedStreams   uint64 = 0x07
	SettingEnableConnectProtocol uint64 = 0x08
	SettingH3Datagram            uint64 = 0x33
)

// ParseSettings parses the payload of the initial SETTINGS frame on a control
// stream. The caller must enforce that SETTINGS is the first control frame and
// appears only once. Unknown extension settings are preserved.
func ParseSettings(payload []byte) (Settings, error) {
	var settings Settings
	var seenLow uint64
	for len(payload) > 0 {
		id, rest, err := quic.ReadVarint(payload)
		if err != nil {
			return Settings{}, ErrMalformedFrame
		}
		value, rest, err := quic.ReadVarint(rest)
		if err != nil {
			return Settings{}, ErrMalformedFrame
		}
		if id < 64 {
			bit := uint64(1) << id
			if seenLow&bit != 0 {
				return Settings{}, ErrDuplicateSetting
			}
			seenLow |= bit
		} else if _, ok := settings.Other[id]; ok {
			return Settings{}, ErrDuplicateSetting
		}
		payload = rest
		switch id {
		case 0x02, SettingMaxConcurrentStreams, SettingInitialWindowSize, SettingMaxFrameSize:
			return Settings{}, ErrReservedSetting
		case SettingQPACKMaxTableCapacity:
			settings.QPACKMaxTableCapacity = value
		case SettingMaxFieldSectionSize:
			settings.MaxFieldSectionSize = value
		case SettingQPACKBlockedStreams:
			settings.QPACKBlockedStreams = value
		case SettingEnableConnectProtocol:
			if value > 1 {
				return Settings{}, ErrMalformedFrame
			}
			settings.EnableConnectProtocol = value == 1
		case SettingH3Datagram:
			if value > 1 {
				return Settings{}, ErrMalformedFrame
			}
			settings.H3Datagram = value == 1
		default:
			if settings.Other == nil {
				settings.Other = make(map[uint64]uint64)
			}
			settings.Other[id] = value
		}
	}
	return settings, nil
}

func AppendSettings(settings Settings) ([]byte, error) {
	type settingValue struct {
		id    uint64
		value uint64
	}
	values := make([]settingValue, 0, 5+len(settings.Other))
	if settings.QPACKMaxTableCapacity > 0 {
		values = append(values, settingValue{SettingQPACKMaxTableCapacity, settings.QPACKMaxTableCapacity})
	}
	if settings.MaxFieldSectionSize > 0 {
		values = append(values, settingValue{SettingMaxFieldSectionSize, settings.MaxFieldSectionSize})
	}
	if settings.QPACKBlockedStreams > 0 {
		values = append(values, settingValue{SettingQPACKBlockedStreams, settings.QPACKBlockedStreams})
	}
	if settings.EnableConnectProtocol {
		values = append(values, settingValue{SettingEnableConnectProtocol, 1})
	}
	if settings.H3Datagram {
		values = append(values, settingValue{SettingH3Datagram, 1})
	}
	for id, value := range settings.Other {
		if id == 0x02 || id == SettingMaxConcurrentStreams || id == SettingInitialWindowSize || id == SettingMaxFrameSize || id == SettingQPACKMaxTableCapacity || id == SettingMaxFieldSectionSize || id == SettingQPACKBlockedStreams || id == SettingEnableConnectProtocol || id == SettingH3Datagram {
			return nil, ErrReservedSetting
		}
		values = append(values, settingValue{id, value})
	}
	// Stable ordering makes SETTINGS packets reproducible and easier to inspect.
	sort.Slice(values, func(i, j int) bool { return values[i].id < values[j].id })
	payload := make([]byte, 0, len(values)*4)
	for _, setting := range values {
		var err error
		payload, err = quic.AppendVarint(payload, setting.id)
		if err != nil {
			return nil, err
		}
		payload, err = quic.AppendVarint(payload, setting.value)
		if err != nil {
			return nil, err
		}
	}
	return AppendFrame(nil, FrameSettings, payload)
}

// AppendGoAway encodes an RFC 9114 GOAWAY frame carrying streamOrPushID.
func AppendGoAway(dst []byte, streamOrPushID uint64) ([]byte, error) {
	payload, err := quic.AppendVarint(nil, streamOrPushID)
	if err != nil {
		return dst, err
	}
	return AppendFrame(dst, FrameGoAway, payload)
}
