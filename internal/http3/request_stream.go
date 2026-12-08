package http3

import "errors"

var (
	ErrRequestStreamState   = errors.New("http3: invalid request stream state")
	ErrRequestBodyTooLarge  = errors.New("http3: request body exceeds configured limit")
	ErrRequestContentLength = errors.New("http3: request content length mismatch")
)

// RequestStreamConfig bounds a single request stream's HTTP content. A zero
// limit selects a conservative default; CONNECT tunnel bytes are streamed
// without a cumulative body-size cap. The connection layer should also enforce
// aggregate per-connection limits before creating request streams.
type RequestStreamConfig struct {
	MaxFrameSize          uint64
	MaxFieldSectionBytes  int
	MaxFields             int
	MaxBodyBytes          int64
	EnableExtendedConnect bool
	QPACKDecoder          *QPACKDecoder
}

// RequestStreamCallbacks receive decoded request components. OnData is called
// synchronously and its byte slice is valid only for the callback duration.
// Callbacks must not block on network writes or retain data without copying.
type RequestStreamCallbacks struct {
	OnHead            func(RequestHead) error
	OnData            func([]byte) error
	OnTrailers        func([]Field) error
	OnDone            func() error
	OnQPACKSectionAck func() error
}

// RequestStream incrementally validates one client-initiated bidirectional
// HTTP/3 request stream. It deliberately does not buffer the body: the caller
// can connect OnData to a bounded request-body pipe while the application runs.
// Feed and Finish must be called serially for each stream.
type RequestStream struct {
	decoder      *FrameDecoder
	config       RequestStreamConfig
	callbacks    RequestStreamCallbacks
	head         RequestHead
	trailers     []Field
	bodyBytes    int64
	haveHead     bool
	haveTrailers bool
	done         bool
	err          error
}

func NewRequestStream(config RequestStreamConfig, callbacks RequestStreamCallbacks) *RequestStream {
	if config.MaxFrameSize == 0 {
		config.MaxFrameSize = 1 << 20
	}
	if config.MaxFieldSectionBytes <= 0 {
		config.MaxFieldSectionBytes = 64 << 10
	}
	if config.MaxFields <= 0 {
		config.MaxFields = 256
	}
	if config.MaxBodyBytes <= 0 {
		config.MaxBodyBytes = 64 << 20
	}
	return &RequestStream{
		decoder:   NewFrameDecoder(config.MaxFrameSize),
		config:    config,
		callbacks: callbacks,
	}
}

// Feed consumes arbitrary fragments of the QUIC stream's application data.
// fin marks the QUIC FIN and performs the same validation as Finish.
func (s *RequestStream) Feed(chunk []byte, fin bool) error {
	if s == nil {
		return ErrRequestStreamState
	}
	if s.err != nil {
		return s.err
	}
	if s.done {
		return ErrRequestStreamState
	}
	if err := s.decoder.Feed(chunk, s.handleFrame); err != nil {
		s.err = err
		return err
	}
	if fin {
		return s.Finish()
	}
	return nil
}

// Finish validates end-of-stream and notifies the caller exactly once.
func (s *RequestStream) Finish() error {
	if s == nil || s.done {
		return ErrRequestStreamState
	}
	if s.err != nil {
		return s.err
	}
	if err := s.decoder.Finish(); err != nil {
		s.err = err
		return err
	}
	if !s.haveHead {
		s.err = ErrRequestStreamState
		return s.err
	}
	if s.head.Method != "CONNECT" && s.head.HasContentLength && s.bodyBytes != s.head.ContentLength {
		s.err = ErrRequestContentLength
		return s.err
	}
	s.done = true
	if s.callbacks.OnDone != nil {
		if err := s.callbacks.OnDone(); err != nil {
			s.err = err
			return err
		}
	}
	return nil
}

func (s *RequestStream) Head() (RequestHead, bool) {
	if s == nil || !s.haveHead {
		return RequestHead{}, false
	}
	head := s.head
	head.Headers = append([]Field(nil), s.head.Headers...)
	return head, true
}

func (s *RequestStream) Trailers() []Field {
	if s == nil {
		return nil
	}
	return append([]Field(nil), s.trailers...)
}

func (s *RequestStream) BodyBytes() int64 {
	if s == nil {
		return 0
	}
	return s.bodyBytes
}

func (s *RequestStream) handleFrame(frame Frame) error {
	if s.haveTrailers && (frame.Type == FrameHeaders || frame.Type == FrameData) {
		return ErrUnexpectedFrame
	}
	switch frame.Type {
	case FrameHeaders:
		if s.haveHead && s.head.Method == "CONNECT" {
			return ErrUnexpectedFrame
		}
		fields, err := DecodeFieldSectionWithDecoder(frame.Payload, s.config.MaxFieldSectionBytes, s.config.MaxFields, s.config.QPACKDecoder)
		if err != nil {
			return err
		}
		encodedRIC, _, qpackErr := readPrefixInt(frame.Payload, 8)
		if qpackErr != nil {
			return ErrQPACK
		}
		if encodedRIC != 0 && s.callbacks.OnQPACKSectionAck != nil {
			if err := s.callbacks.OnQPACKSectionAck(); err != nil {
				return err
			}
		}
		if !s.haveHead {
			head, err := DecodeRequestHead(fields, s.config.EnableExtendedConnect)
			if err != nil {
				return err
			}
			s.head, s.haveHead = head, true
			if s.callbacks.OnHead != nil {
				return s.callbacks.OnHead(head)
			}
			return nil
		}
		if err := validateTrailers(fields); err != nil {
			return err
		}
		s.trailers = append([]Field(nil), fields...)
		s.haveTrailers = true
		if s.callbacks.OnTrailers != nil {
			return s.callbacks.OnTrailers(append([]Field(nil), fields...))
		}
	case FrameData:
		if !s.haveHead || s.haveTrailers {
			return ErrUnexpectedFrame
		}
		payloadBytes := int64(len(frame.Payload))
		if s.head.Method != "CONNECT" {
			if payloadBytes > s.config.MaxBodyBytes-s.bodyBytes {
				return ErrRequestBodyTooLarge
			}
			if s.head.HasContentLength && payloadBytes > s.head.ContentLength-s.bodyBytes {
				return ErrRequestContentLength
			}
		}
		if payloadBytes > int64(^uint64(0)>>1)-s.bodyBytes {
			s.bodyBytes = int64(^uint64(0) >> 1)
		} else {
			s.bodyBytes += payloadBytes
		}
		if s.callbacks.OnData != nil && len(frame.Payload) != 0 {
			return s.callbacks.OnData(frame.Payload)
		}
	case FrameCancelPush, FrameSettings, FramePushPromise, FrameGoAway, FrameMaxPushID,
		FramePriorityUpdateRequest, FramePriorityUpdatePush:
		return ErrUnexpectedFrame
	default:
		// Extension frame types are ignored as required by HTTP/3. Their payload
		// is still bounded by FrameDecoder before reaching this state machine.
	}
	return nil
}

func validateTrailers(fields []Field) error {
	for _, field := range fields {
		if len(field.Name) == 0 || field.Name[0] == ':' || !validQPACKName(field.Name) || !validFieldValue(field.Value) {
			return ErrMalformedRequest
		}
		switch field.Name {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade",
			"content-length", "host", "trailer", "te":
			return ErrMalformedRequest
		}
	}
	return nil
}
