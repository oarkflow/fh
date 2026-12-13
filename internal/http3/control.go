package http3

import (
	"errors"

	"github.com/oarkflow/fh/internal/quic"
)

var (
	ErrMissingSettings = errors.New("http3: control stream did not start with SETTINGS")
	ErrControlStream   = errors.New("http3: invalid control stream frame")
	ErrHTTP3ID         = errors.New("http3: invalid push or stream identifier")
)

type ControlStreamState struct {
	// PeerIsClient selects the client-to-server GOAWAY payload rules. Client
	// GOAWAY carries a push ID; server GOAWAY carries a client stream ID.
	PeerIsClient     bool
	settingsReceived bool
	Settings         Settings
	Priorities       *PriorityScheduler
	goawaySeen       bool
	lastGoAwayID     uint64
	maxPushID        uint64
	hasMaxPushID     bool
}

// HandleFrame validates the ordering and placement rules for one control
// stream frame. It returns settings only when the peer's initial SETTINGS is
// accepted. The stream parser must separately enforce one control stream per
// connection and treat its closure as a critical-stream error.
func (s *ControlStreamState) HandleFrame(frame Frame) (*Settings, error) {
	if s == nil {
		return nil, ErrControlStream
	}
	if !s.settingsReceived {
		if frame.Type != FrameSettings {
			return nil, ErrMissingSettings
		}
		settings, err := ParseSettings(frame.Payload)
		if err != nil {
			return nil, err
		}
		s.Settings = settings
		s.settingsReceived = true
		return &s.Settings, nil
	}
	if frame.Type == FrameSettings {
		return nil, ErrUnexpectedFrame
	}
	switch frame.Type {
	case FrameData, FrameHeaders, FramePushPromise:
		return nil, ErrUnexpectedFrame
	case FrameGoAway:
		id, rest, err := quic.ReadVarint(frame.Payload)
		if err != nil || len(rest) != 0 {
			return nil, ErrControlStream
		}
		if !s.PeerIsClient && id&0x03 != 0 {
			return nil, ErrHTTP3ID
		}
		if s.goawaySeen && id > s.lastGoAwayID {
			return nil, ErrHTTP3ID
		}
		s.goawaySeen = true
		s.lastGoAwayID = id
	case FrameCancelPush:
		_, rest, err := quic.ReadVarint(frame.Payload)
		if err != nil || len(rest) != 0 {
			return nil, ErrControlStream
		}
		// Neither endpoint in this implementation creates push promises, so a
		// syntactically valid cancellation always references an unknown push ID.
		return nil, ErrHTTP3ID
	case FrameMaxPushID:
		if !s.PeerIsClient {
			return nil, ErrUnexpectedFrame
		}
		id, rest, err := quic.ReadVarint(frame.Payload)
		if err != nil || len(rest) != 0 || id > quic.MaxVarint {
			return nil, ErrControlStream
		}
		if s.hasMaxPushID && id < s.maxPushID {
			return nil, ErrHTTP3ID
		}
		s.maxPushID, s.hasMaxPushID = id, true
	case FramePriorityUpdateRequest:
		if !s.PeerIsClient {
			return nil, ErrUnexpectedFrame
		}
		id, rest, err := quic.ReadVarint(frame.Payload)
		if err != nil {
			return nil, ErrMalformedFrame
		}
		if id&0x03 != 0 {
			return nil, ErrHTTP3ID
		}
		if s.Priorities == nil {
			s.Priorities = NewPriorityScheduler()
		}
		s.Priorities.Set(id, ParsePriority(string(rest)))
	case FramePriorityUpdatePush:
		if !s.PeerIsClient {
			return nil, ErrUnexpectedFrame
		}
		if _, _, err := quic.ReadVarint(frame.Payload); err != nil {
			return nil, ErrMalformedFrame
		}
		// fh does not create or accept server push promises.
		return nil, ErrHTTP3ID
	}
	return nil, nil
}

func (s *ControlStreamState) SettingsReceived() bool { return s != nil && s.settingsReceived }

// PriorityFor returns the latest RFC 9218 priority for streamID.
func (s *ControlStreamState) PriorityFor(streamID uint64) StreamPriority {
	if s == nil || s.Priorities == nil {
		return DefaultStreamPriority()
	}
	return s.Priorities.Get(streamID)
}
