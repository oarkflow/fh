package http3

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/oarkflow/fh/internal/quic"
)

var (
	ErrHTTP3Connection       = errors.New("http3: connection error")
	ErrHTTP3StreamCreation   = errors.New("http3: peer created a forbidden stream")
	ErrMalformedResponse     = errors.New("http3: malformed response")
	ErrResponseContentLength = errors.New("http3: response content length mismatch")
	ErrCriticalStream        = errors.New("http3: critical stream closed")
	ErrDuplicateControl      = errors.New("http3: duplicate critical stream")
	ErrQPACKEncoderStream    = errors.New("http3: QPACK encoder stream error")
	ErrQPACKDecoderStream    = errors.New("http3: QPACK decoder stream error")
)

type ServerConnConfig struct {
	Handler                http.Handler
	Request                RequestStreamConfig
	QPACKMaxTableCapacity  uint64
	MaxConcurrentRequests  int
	MaxResponseFrameSize   int
	MaxResponseHeaderBytes int
	EnableConnectProtocol  bool
	RemoteAddr             string
	TLSState               tls.ConnectionState
	OnSettings             func(Settings)
	OnWriteReady           func()
	OnError                func(error)
}

// ServerConn runs HTTP/3 over one fh QUIC connection. It owns the HTTP/3
// critical streams, request framing, and response serialization; packet I/O
// and scheduling remain with the connection's UDP endpoint.
type ServerConn struct {
	core   *quic.ConnectionCore
	cfg    ServerConnConfig
	ctx    context.Context
	cancel context.CancelFunc

	mu               sync.Mutex
	qpackFeedbackMu  sync.Mutex
	qpackEncodeMu    sync.Mutex
	started          bool
	closed           bool
	connErr          error
	control          *quic.SendStream
	qpackEncoderSend *quic.SendStream
	qpackDecoderSend *quic.SendStream
	qpackEncoder     *QPACKEncoder
	qpackDecoder     *QPACKDecoder
	goawaySent       bool
	goawaySending    bool
	goawayDone       chan struct{}
	goawayStreamID   uint64
	hasAcceptedBidi  bool
	maxAcceptedBidi  uint64
	activeRequests   int
	drained          chan struct{}
	critical         map[uint64]bool
	seenStreams      map[uint64]struct{}
	activeStreams    map[uint64]*quic.RecvStream
	activeBodies     map[uint64]*io.PipeReader
	activeCancels    map[uint64]context.CancelFunc
	settings         Settings
	settingsSeen     bool
	requestSlots     chan struct{}
}

// ErrorCodeFor maps an HTTP/3 or QPACK error to its RFC 9114 / RFC 9204 wire
// error code.
func ErrorCodeFor(err error) uint64 {
	switch {
	case err == nil:
		return ErrorNoError
	case errors.Is(err, ErrMissingSettings):
		return ErrorMissingSettings
	case errors.Is(err, ErrDuplicateControl), errors.Is(err, ErrCriticalStream):
		return ErrorClosedCriticalStream
	case errors.Is(err, ErrQPACKEncoderStream):
		return ErrorQPACKEncoderStream
	case errors.Is(err, ErrQPACKDecoderStream):
		return ErrorQPACKDecoderStream
	case errors.Is(err, ErrHTTP3StreamCreation):
		return ErrorStreamCreation
	case errors.Is(err, ErrQPACK), errors.Is(err, ErrQPACKBlocked):
		return ErrorQPACKDecompression
	case errors.Is(err, ErrDuplicateSetting), errors.Is(err, ErrReservedSetting):
		return ErrorSettings
	case errors.Is(err, ErrHTTP3ID):
		return ErrorID
	case errors.Is(err, ErrMalformedFrame):
		return ErrorFrame
	case errors.Is(err, ErrFrameLimit):
		return ErrorExcessiveLoad
	case errors.Is(err, ErrUnexpectedFrame), errors.Is(err, ErrRequestStreamState):
		return ErrorFrameUnexpected
	case errors.Is(err, ErrControlStream):
		return ErrorFrame
	case errors.Is(err, ErrMalformedRequest):
		return ErrorMessage
	case errors.Is(err, ErrMalformedResponse):
		return ErrorMessage
	case errors.Is(err, ErrResponseContentLength):
		return ErrorMessage
	default:
		return ErrorInternal
	}
}

func NewServerConn(core *quic.ConnectionCore, config ServerConnConfig) (*ServerConn, error) {
	if core == nil {
		return nil, ErrHTTP3Connection
	}
	if config.Handler == nil {
		config.Handler = http.NotFoundHandler()
	}
	if config.MaxConcurrentRequests <= 0 {
		config.MaxConcurrentRequests = 128
	}
	if config.MaxResponseFrameSize <= 0 {
		config.MaxResponseFrameSize = 16 << 10
	}
	if config.MaxResponseHeaderBytes <= 0 {
		config.MaxResponseHeaderBytes = 64 << 10
	}
	if config.Request.MaxFrameSize == 0 {
		config.Request.MaxFrameSize = 1 << 20
	}
	if config.Request.MaxFieldSectionBytes <= 0 {
		config.Request.MaxFieldSectionBytes = 64 << 10
	}
	if config.QPACKMaxTableCapacity == 0 {
		config.QPACKMaxTableCapacity = 4096
	}
	qpackDecoder, err := NewQPACKDecoder(config.QPACKMaxTableCapacity)
	if err != nil {
		return nil, err
	}
	qpackEncoder, err := NewQPACKEncoder(0)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &ServerConn{
		core: core, cfg: config, ctx: ctx, cancel: cancel, qpackDecoder: qpackDecoder, qpackEncoder: qpackEncoder,
		critical: make(map[uint64]bool), seenStreams: make(map[uint64]struct{}),
		activeStreams: make(map[uint64]*quic.RecvStream),
		activeBodies:  make(map[uint64]*io.PipeReader), activeCancels: make(map[uint64]context.CancelFunc),
		requestSlots: make(chan struct{}, config.MaxConcurrentRequests),
	}, nil
}

// Start opens the HTTP/3 control, QPACK encoder, and QPACK decoder streams and
// sends SETTINGS with a bounded dynamic QPACK table and no blocked streams.
func (c *ServerConn) Start() error {
	if c == nil || !c.core.Ready() {
		return ErrHTTP3Connection
	}
	c.mu.Lock()
	if c.started || c.closed {
		c.mu.Unlock()
		return ErrHTTP3Connection
	}
	c.started = true
	c.mu.Unlock()

	control, err := c.openUni(StreamControl)
	if err != nil {
		return c.fail(err)
	}
	encoder, err := c.openUni(StreamQPACKEncoder)
	if err != nil {
		return c.fail(err)
	}
	decoder, err := c.openUni(StreamQPACKDecoder)
	if err != nil {
		return c.fail(err)
	}
	settings := Settings{
		QPACKMaxTableCapacity: c.cfg.QPACKMaxTableCapacity,
		MaxFieldSectionSize:   uint64(c.cfg.Request.MaxFieldSectionBytes),
		EnableConnectProtocol: c.cfg.EnableConnectProtocol,
	}
	settingsFrame, err := AppendSettings(settings)
	if err != nil {
		return c.fail(err)
	}
	if err := writeQUICStream(c.ctx, control, settingsFrame); err != nil {
		return c.fail(err)
	}
	c.mu.Lock()
	c.control = control
	c.qpackEncoderSend = encoder
	c.qpackDecoderSend = decoder
	c.mu.Unlock()
	c.notifyWriteReady()
	return nil
}

func (c *ServerConn) openUni(streamType uint64) (*quic.SendStream, error) {
	_, stream, err := c.core.OpenUnidirectionalStream(0)
	if err != nil {
		return nil, err
	}
	typ, err := quic.AppendVarint(nil, streamType)
	if err != nil {
		return nil, err
	}
	if err := writeQUICStream(c.ctx, stream, typ); err != nil {
		return nil, err
	}
	return stream, nil
}

// HandleIncomingStream attaches a newly admitted peer stream from ConnectionCore.
// The send half is required for request streams and ignored for unidirectional
// streams. Calls should happen once per peer stream ID.
func (c *ServerConn) HandleIncomingStream(streamID uint64, receive *quic.RecvStream, send *quic.SendStream) error {
	if c == nil || receive == nil || streamID > quic.MaxVarint || streamID&1 != 0 {
		return quic.ErrStreamState
	}
	c.mu.Lock()
	if !c.started || c.closed {
		c.mu.Unlock()
		return ErrHTTP3Connection
	}
	if _, exists := c.seenStreams[streamID]; exists {
		c.mu.Unlock()
		// ConnectionCore reports stream data on each newly accepted STREAM
		// frame. Dispatching it again must not start a second HTTP request.
		if receive.Stopped() && receive.FinalSizeKnown() {
			if c.core.RetireStream(streamID) {
				c.mu.Lock()
				delete(c.seenStreams, streamID)
				delete(c.activeStreams, streamID)
				c.mu.Unlock()
				c.queueFlowControl()
			}
		}
		return nil
	}
	if streamID&0x03 == 0 && send == nil {
		var ok bool
		send, ok = c.core.SendStream(streamID)
		if !ok {
			c.mu.Unlock()
			return quic.ErrStreamState
		}
	}
	if streamID&0x03 == 0 && send.Closed() {
		// STOP_SENDING can be applied by QUIC before this event is dispatched.
		// Do not start an HTTP handler for a request the peer already canceled.
		c.seenStreams[streamID] = struct{}{}
		c.activeStreams[streamID] = receive
		c.mu.Unlock()
		_ = c.cancelQPACKStream(streamID)
		_ = c.core.StopReceivingStream(streamID, ErrorRequestCancelled)
		c.queueFlowControl()
		if receive.FinalSizeKnown() && c.core.RetireStream(streamID) {
			c.mu.Lock()
			delete(c.seenStreams, streamID)
			delete(c.activeStreams, streamID)
			c.mu.Unlock()
			c.queueFlowControl()
		}
		return nil
	}
	if streamID&0x03 == 0 {
		if (c.goawaySent || c.goawaySending) && streamID >= c.goawayStreamID {
			c.seenStreams[streamID] = struct{}{}
			c.mu.Unlock()
			_ = c.cancelQPACKStream(streamID)
			if send != nil {
				_ = send.Abort(ErrorRequestRejected)
			}
			_ = c.core.StopReceivingStream(streamID, ErrorRequestRejected)
			if c.core.RetireStream(streamID) {
				c.mu.Lock()
				delete(c.seenStreams, streamID)
				c.mu.Unlock()
			}
			c.queueFlowControl()
			return nil
		}
		if !c.hasAcceptedBidi || streamID > c.maxAcceptedBidi {
			c.hasAcceptedBidi = true
			c.maxAcceptedBidi = streamID
		}
		c.activeRequests++
	}
	c.seenStreams[streamID] = struct{}{}
	c.activeStreams[streamID] = receive
	c.mu.Unlock()

	switch streamID & 0x03 {
	case 0:
		go c.serveRequest(streamID, receive, send)
	case 2:
		go c.serveUnidirectional(streamID, receive)
	default:
		c.removeIncoming(streamID)
		return c.fail(fmt.Errorf("%w: peer opened invalid stream direction", ErrHTTP3Connection))
	}
	return nil
}

// HandleConnectionEvents dispatches receive-stream events emitted by
// ConnectionCore. Call Start after the QUIC handshake reaches ConnectionReady,
// then pass each datagram's events here. Repeated stream-frame events are
// deduplicated by stream ID.
func (c *ServerConn) HandleConnectionEvents(events []quic.ConnectionEvent) error {
	if c == nil {
		return ErrHTTP3Connection
	}
	for _, event := range events {
		if event.Kind == quic.ConnectionFrameReceived && event.Frame.Type == uint64(quic.FrameStopSending) && event.Frame.StreamID&0x03 == 0 {
			c.cancelRequestForPeerStop(event.Frame.StreamID)
			continue
		}
		if event.Kind != quic.ConnectionStreamData && event.Kind != quic.ConnectionStreamReset {
			continue
		}
		if event.Stream == nil {
			// StreamManager suppresses frames for receive streams whose final
			// state has already been retired.
			continue
		}
		if err := c.HandleIncomingStream(event.StreamID, event.Stream, nil); err != nil {
			return c.fail(err)
		}
	}
	return nil
}

func (c *ServerConn) cancelRequestForPeerStop(streamID uint64) {
	c.mu.Lock()
	cancel := c.activeCancels[streamID]
	body := c.activeBodies[streamID]
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if body != nil {
		_ = body.CloseWithError(context.Canceled)
	}
	// ConnectionCore creates peer bidirectional receive state when it first
	// observes STOP_SENDING, even if HTTP/3 has not dispatched request DATA yet.
	// Stop that receive half as well so a canceled, headerless stream cannot
	// retain QUIC stream state indefinitely.
	if err := c.core.StopReceivingStream(streamID, ErrorRequestCancelled); err == nil {
		c.queueFlowControl()
	}
}

func (c *ServerConn) serveUnidirectional(streamID uint64, receive *quic.RecvStream) {
	defer c.removeIncoming(streamID)
	streamType, err := readQUICVarint(receive)
	if err != nil {
		if c.ctx.Err() == nil {
			c.fail(fmt.Errorf("%w: missing unidirectional stream type", ErrHTTP3Connection))
		}
		return
	}
	switch streamType {
	case StreamControl, StreamQPACKEncoder, StreamQPACKDecoder:
		if err := c.claimCritical(streamType); err != nil {
			c.fail(err)
			return
		}
	case StreamPush:
		c.fail(fmt.Errorf("%w: client push stream", ErrHTTP3StreamCreation))
		return
	default:
		c.drain(receive)
		return
	}

	switch streamType {
	case StreamControl:
		err = c.readControlStream(receive)
	case StreamQPACKEncoder:
		err = c.readQPACKEncoderStream(receive)
	case StreamQPACKDecoder:
		err = c.readQPACKDecoderStream(receive)
	}
	if err != nil && c.ctx.Err() == nil {
		c.fail(err)
	}
}

func (c *ServerConn) claimCritical(streamType uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.critical[streamType] {
		return ErrDuplicateControl
	}
	c.critical[streamType] = true
	return nil
}

func (c *ServerConn) readControlStream(receive *quic.RecvStream) error {
	state := &ControlStreamState{PeerIsClient: true}
	decoder := NewFrameDecoder(c.cfg.Request.MaxFrameSize)
	buf := make([]byte, 16<<10)
	for {
		n, err := receive.Read(buf)
		if n > 0 {
			if parseErr := decoder.Feed(buf[:n], func(frame Frame) error {
				settings, frameErr := state.HandleFrame(frame)
				if frameErr != nil {
					return frameErr
				}
				if settings != nil {
					encoderCapacity := settings.QPACKMaxTableCapacity
					if encoderCapacity > MaxQPACKDynamicCapacity {
						encoderCapacity = MaxQPACKDynamicCapacity
					}
					qpackEncoder, encoderErr := NewQPACKEncoder(encoderCapacity)
					if encoderErr != nil {
						return encoderErr
					}
					c.qpackEncodeMu.Lock()
					c.mu.Lock()
					c.settings = *settings
					c.settingsSeen = true
					c.qpackEncoder = qpackEncoder
					c.mu.Unlock()
					c.qpackEncodeMu.Unlock()
					if c.cfg.OnSettings != nil {
						c.notifySettings(*settings)
					}
				}
				return nil
			}); parseErr != nil {
				// Preserve the specific parser error as well as its control-stream
				// context so ErrorCodeFor can emit H3_MISSING_SETTINGS,
				// H3_SETTINGS_ERROR, H3_ID_ERROR, or H3_FRAME_ERROR as appropriate.
				return fmt.Errorf("%w: %w", ErrControlStream, parseErr)
			}
			c.queueFlowControl()
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if c.ctx.Err() != nil {
					return nil
				}
				if err := decoder.Finish(); err != nil {
					return err
				}
				return ErrCriticalStream
			}
			return err
		}
	}
}

func (c *ServerConn) readQPACKEncoderStream(receive *quic.RecvStream) error {
	buf := make([]byte, 16<<10)
	for {
		n, err := receive.Read(buf)
		if n > 0 {
			inserted, decodeErr := c.qpackDecoder.FeedEncoderStream(buf[:n])
			if decodeErr != nil {
				return decodeErr
			}
			c.queueFlowControl()
			if inserted != 0 {
				feedback, appendErr := appendQPACKInsertCountIncrement(nil, inserted)
				if appendErr != nil {
					return appendErr
				}
				if writeErr := c.writeQPACKFeedback(feedback); writeErr != nil {
					return writeErr
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && c.ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return ErrCriticalStream
			}
			return err
		}
	}
}

func (c *ServerConn) acknowledgeQPACKSection(streamID uint64) error {
	feedback, err := appendQPACKSectionAcknowledgment(nil, streamID)
	if err != nil {
		return err
	}
	return c.writeQPACKFeedback(feedback)
}

// cancelQPACKStream releases encoder-side references when a request stream is
// abandoned before its field sections are fully consumed.
func (c *ServerConn) cancelQPACKStream(streamID uint64) error {
	if streamID > quic.MaxVarint || streamID&0x03 != 0 {
		return ErrQPACKDecoderStream
	}
	feedback, err := appendQPACKStreamCancellation(nil, streamID)
	if err != nil {
		return err
	}
	return c.writeQPACKFeedback(feedback)
}

func (c *ServerConn) writeQPACKFeedback(wire []byte) error {
	c.qpackFeedbackMu.Lock()
	defer c.qpackFeedbackMu.Unlock()
	c.mu.Lock()
	stream := c.qpackDecoderSend
	closed := c.closed
	c.mu.Unlock()
	if closed || stream == nil {
		return ErrHTTP3Connection
	}
	if err := writeQUICStream(c.ctx, stream, wire); err != nil {
		return err
	}
	c.notifyWriteReady()
	return nil
}

func (c *ServerConn) readQPACKDecoderStream(receive *quic.RecvStream) error {
	buf := make([]byte, 16<<10)
	for {
		n, err := receive.Read(buf)
		if n > 0 {
			c.qpackEncodeMu.Lock()
			c.mu.Lock()
			encoder := c.qpackEncoder
			c.mu.Unlock()
			if encoder == nil {
				c.qpackEncodeMu.Unlock()
				return ErrQPACKDecoderStream
			}
			if decodeErr := encoder.FeedDecoderStream(buf[:n]); decodeErr != nil {
				c.qpackEncodeMu.Unlock()
				return decodeErr
			}
			c.qpackEncodeMu.Unlock()
			c.queueFlowControl()
		}
		if err != nil {
			if errors.Is(err, io.EOF) && c.ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return ErrCriticalStream
			}
			return err
		}
	}
}

func (c *ServerConn) writeResponseFields(streamID uint64, send *quic.SendStream, fields []Field, maxBytes int) error {
	c.qpackEncodeMu.Lock()
	defer c.qpackEncodeMu.Unlock()
	c.mu.Lock()
	encoder := c.qpackEncoder
	encoderStream := c.qpackEncoderSend
	closed := c.closed
	peerFieldLimit := c.settings.MaxFieldSectionSize
	settingsSeen := c.settingsSeen
	c.mu.Unlock()
	if closed || encoder == nil || encoderStream == nil || send == nil {
		return ErrHTTP3Connection
	}
	if send.Closed() {
		return quic.ErrSendStreamClosed
	}
	if settingsSeen && peerFieldLimit != 0 && peerFieldLimit < uint64(maxBytes) {
		maxBytes = int(peerFieldLimit)
	}
	instructions, section, err := encoder.Encode(streamID, fields, maxBytes)
	if err != nil {
		return err
	}
	if len(instructions) != 0 {
		if err := writeQUICStream(c.ctx, encoderStream, instructions); err != nil {
			c.fail(err)
			return err
		}
		c.notifyWriteReady()
	}
	frame, err := AppendFrame(nil, FrameHeaders, section)
	if err != nil {
		encoder.DiscardPendingSection(streamID)
		return err
	}
	n, err := send.WriteContext(c.ctx, frame)
	if err != nil {
		if n == 0 {
			encoder.DiscardPendingSection(streamID)
		}
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	c.notifyWriteReady()
	return nil
}

func (c *ServerConn) serveRequest(streamID uint64, receive *quic.RecvStream, send *quic.SendStream) {
	defer c.removeIncoming(streamID)
	var qpackCancelOnce sync.Once
	cancelQPACK := func() {
		qpackCancelOnce.Do(func() { _ = c.cancelQPACKStream(streamID) })
	}
	if send == nil || send.Closed() {
		cancelQPACK()
		_ = c.core.StopReceivingStream(streamID, ErrorRequestCancelled)
		c.queueFlowControl()
		return
	}
	select {
	case c.requestSlots <- struct{}{}:
		defer func() { <-c.requestSlots }()
	default:
		cancelQPACK()
		writer := newResponseWriter(c, streamID, send, "", c.cfg.MaxResponseFrameSize, c.cfg.MaxResponseHeaderBytes)
		writer.WriteHeader(http.StatusServiceUnavailable)
		_ = writer.finish()
		_ = c.core.StopReceivingStream(streamID, ErrorRequestRejected)
		c.queueFlowControl()
		return
	}
	bodyReader, bodyWriter := io.Pipe()
	c.mu.Lock()
	c.activeBodies[streamID] = bodyReader
	c.mu.Unlock()
	defer bodyReader.Close()
	defer bodyWriter.Close()
	reqCtx, cancel := context.WithCancel(c.ctx)
	c.mu.Lock()
	c.activeCancels[streamID] = cancel
	c.mu.Unlock()
	defer cancel()
	if send.Closed() {
		cancel()
		cancelQPACK()
		_ = bodyReader.CloseWithError(context.Canceled)
		_ = c.core.StopReceivingStream(streamID, ErrorRequestCancelled)
		c.queueFlowControl()
		return
	}
	response := newResponseWriter(c, streamID, send, "", c.cfg.MaxResponseFrameSize, c.cfg.MaxResponseHeaderBytes)
	handlerDone := make(chan struct{})
	var handlerStarted atomic.Bool
	var requestFinished atomic.Bool
	var request *http.Request

	callbacks := RequestStreamCallbacks{
		OnHead: func(head RequestHead) error {
			req, err := c.makeRequest(head, bodyReader, reqCtx)
			if err != nil {
				return err
			}
			request = req
			response.setMethod(head.Method)
			handlerStarted.Store(true)
			go func() {
				defer close(handlerDone)
				defer func() {
					if recovered := recover(); recovered != nil {
						response.WriteHeader(http.StatusInternalServerError)
					}
					_ = response.finish()
					if !requestFinished.Load() {
						cancelQPACK()
						_ = c.core.StopReceivingStream(streamID, ErrorRequestCancelled)
						c.queueFlowControl()
						_ = bodyReader.CloseWithError(io.ErrClosedPipe)
					}
					cancel()
				}()
				c.cfg.Handler.ServeHTTP(response, req)
			}()
			return nil
		},
		OnData: func(data []byte) error {
			_, err := bodyWriter.Write(data)
			return err
		},
		OnTrailers: func(fields []Field) error {
			if request == nil {
				return ErrRequestStreamState
			}
			if request.Trailer == nil {
				request.Trailer = make(http.Header)
			}
			for _, field := range fields {
				request.Trailer.Add(http.CanonicalHeaderKey(field.Name), field.Value)
			}
			return nil
		},
		OnDone: func() error {
			requestFinished.Store(true)
			return bodyWriter.Close()
		},
		OnQPACKSectionAck: func() error {
			return c.acknowledgeQPACKSection(streamID)
		},
	}
	parserConfig := c.cfg.Request
	parserConfig.EnableExtendedConnect = c.cfg.EnableConnectProtocol
	parserConfig.QPACKDecoder = c.qpackDecoder
	parser := NewRequestStream(parserConfig, callbacks)
	buf := make([]byte, 16<<10)
	var readErr error
	for {
		n, err := receive.Read(buf)
		if n > 0 {
			if parseErr := parser.Feed(buf[:n], false); parseErr != nil {
				readErr = parseErr
				break
			}
			c.queueFlowControl()
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				readErr = parser.Feed(nil, true)
				break
			}
			readErr = err
			break
		}
	}

	if readErr != nil {
		_ = bodyWriter.CloseWithError(readErr)
		if errors.Is(readErr, io.ErrClosedPipe) && handlerDoneIsClosed(handlerDone) {
			return
		}
		if errors.Is(readErr, ErrQPACK) || errors.Is(readErr, ErrQPACKBlocked) {
			// A field section that cannot be decompressed is a connection error
			// under QPACK, even when it arrived on an otherwise valid request
			// stream. The endpoint maps this to QPACK_DECOMPRESSION_FAILED.
			cancelQPACK()
			c.fail(readErr)
			return
		}
		if errors.Is(readErr, ErrUnexpectedFrame) || errors.Is(readErr, ErrMalformedFrame) || errors.Is(readErr, ErrFrameLimit) {
			// Invalid HTTP/3 frame order and malformed frame encoding are
			// connection errors. A malformed HTTP message remains a request
			// stream error and is handled below.
			cancelQPACK()
			c.fail(readErr)
			return
		}
		var reset quic.StreamResetError
		if errors.As(readErr, &reset) {
			cancelQPACK()
			_ = send.Abort(ErrorRequestCancelled)
			c.notifyWriteReady()
			cancel()
			return
		}
		if !handlerStarted.Load() {
			status := http.StatusBadRequest
			if errors.Is(readErr, ErrRequestBodyTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			response.WriteHeader(status)
			_ = response.finish()
		}
		cancelQPACK()
		_ = c.core.StopReceivingStream(streamID, ErrorMessage)
		c.queueFlowControl()
		cancel()
		if handlerStarted.Load() {
			_ = bodyReader.CloseWithError(readErr)
		}
		return
	}

	if !handlerStarted.Load() {
		response.WriteHeader(http.StatusBadRequest)
		_ = response.finish()
		return
	}
	select {
	case <-handlerDone:
	case <-c.ctx.Done():
		cancel()
		cancelQPACK()
		_ = bodyReader.CloseWithError(context.Canceled)
	}
}

func (c *ServerConn) makeRequest(head RequestHead, body io.ReadCloser, ctx context.Context) (*http.Request, error) {
	var requestURL *url.URL
	var err error
	if head.Method == http.MethodConnect && head.Protocol == "" {
		requestURL = &url.URL{Host: head.Authority}
	} else if head.Path == "*" && head.Method == http.MethodOptions {
		requestURL = &url.URL{Path: "*"}
	} else {
		requestURL, err = url.ParseRequestURI(head.Path)
		if err != nil {
			return nil, ErrMalformedRequest
		}
	}
	requestURL.Scheme = head.Scheme
	if head.Authority != "" {
		authority, parseErr := url.Parse("//" + head.Authority)
		if parseErr != nil {
			return nil, ErrMalformedRequest
		}
		requestURL.Host = authority.Host
		requestURL.User = authority.User
	}
	header := make(http.Header)
	var cookies []string
	for _, field := range head.Headers {
		if field.Name == "host" {
			continue
		}
		if head.Method == http.MethodConnect && field.Name == "content-length" {
			// CONNECT DATA carries tunnel bytes in HTTP/3, not request content
			// framed by Content-Length.
			continue
		}
		if field.Name == "cookie" {
			cookies = append(cookies, field.Value)
			continue
		}
		header.Add(http.CanonicalHeaderKey(field.Name), field.Value)
	}
	if len(cookies) != 0 {
		header.Set("Cookie", strings.Join(cookies, "; "))
	}
	contentLength := int64(-1)
	if head.HasContentLength && head.Method != http.MethodConnect {
		contentLength = head.ContentLength
	}
	req := &http.Request{
		Method: head.Method, URL: requestURL, Proto: "HTTP/3.0", ProtoMajor: 3, ProtoMinor: 0,
		Header: header, Body: body, ContentLength: contentLength, Host: requestURL.Host,
		RequestURI: head.Path, RemoteAddr: c.cfg.RemoteAddr, TLS: &c.cfg.TLSState,
	}
	return req.WithContext(withExtendedConnectProtocol(ctx, head.Protocol)), nil
}

func readQUICVarint(stream io.Reader) (uint64, error) {
	var encoded [8]byte
	if _, err := io.ReadFull(stream, encoded[:1]); err != nil {
		return 0, err
	}
	n := 1 << (encoded[0] >> 6)
	if _, err := io.ReadFull(stream, encoded[1:n]); err != nil {
		return 0, err
	}
	value, rest, err := quic.ReadVarint(encoded[:n])
	if err != nil || len(rest) != 0 {
		return 0, ErrMalformedFrame
	}
	return value, nil
}

func (c *ServerConn) drain(receive *quic.RecvStream) {
	buf := make([]byte, 16<<10)
	for {
		_, err := receive.Read(buf)
		c.queueFlowControl()
		if err != nil {
			return
		}
	}
}

func (c *ServerConn) queueFlowControl() {
	if _, err := c.core.QueueReceiveFlowControlUpdates(); err == nil {
		c.notifyWriteReady()
	}
}

func (c *ServerConn) notifyWriteReady() {
	if c.cfg.OnWriteReady != nil {
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					c.fail(fmt.Errorf("http3: write-ready callback panic: %v", recovered))
				}
			}()
			c.cfg.OnWriteReady()
		}()
	}
}

func (c *ServerConn) notifySettings(settings Settings) {
	if c.cfg.OnSettings == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			c.fail(fmt.Errorf("http3: settings callback panic: %v", recovered))
		}
	}()
	c.cfg.OnSettings(settings)
}

func (c *ServerConn) fail(err error) error {
	if c == nil || err == nil {
		return err
	}
	notify := false
	c.mu.Lock()
	if c.connErr != nil {
		err = c.connErr
	} else {
		c.connErr = err
		c.closed = true
		c.cancel()
		notify = true
	}
	c.mu.Unlock()
	if notify {
		// Wake blocked stream readers and request handlers before returning a
		// terminal connection error to the endpoint.
		c.Close()
		if c.cfg.OnError != nil {
			func() {
				defer func() { _ = recover() }()
				c.cfg.OnError(err)
			}()
		}
	}
	return err
}

func (c *ServerConn) removeIncoming(streamID uint64) {
	retired := c.core.RetireStream(streamID)
	c.mu.Lock()
	delete(c.activeStreams, streamID)
	delete(c.activeBodies, streamID)
	delete(c.activeCancels, streamID)
	if retired {
		delete(c.seenStreams, streamID)
	}
	if streamID&0x03 == 0 && c.activeRequests > 0 {
		c.activeRequests--
		if c.activeRequests == 0 && c.drained != nil {
			close(c.drained)
			c.drained = nil
		}
	}
	c.mu.Unlock()
	c.queueFlowControl()
}

// SendGoAway transmits an HTTP/3 GOAWAY frame on the server control stream and
// rejects any subsequent peer request streams at or above the advertised ID.
func (c *ServerConn) SendGoAway() error {
	if c == nil {
		return ErrHTTP3Connection
	}
	if err := c.sendGoAway(c.ctx); err != nil {
		return c.fail(err)
	}
	return nil
}

// Shutdown sends GOAWAY and waits for active HTTP/3 requests to finish or ctx
// to expire before closing the connection.
func (c *ServerConn) Shutdown(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.sendGoAway(ctx); err != nil {
		c.Close()
		return err
	}
	c.mu.Lock()
	if c.activeRequests == 0 {
		c.mu.Unlock()
		c.Close()
		return nil
	}
	if c.drained == nil {
		c.drained = make(chan struct{})
	}
	drained := c.drained
	c.mu.Unlock()

	select {
	case <-drained:
	case <-ctx.Done():
	case <-c.ctx.Done():
	}
	c.Close()
	return ctx.Err()
}

func (c *ServerConn) sendGoAway(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return ErrHTTP3Connection
		}
		if c.goawaySent {
			c.mu.Unlock()
			return nil
		}
		if c.goawaySending {
			done := c.goawayDone
			c.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			case <-c.ctx.Done():
				return ErrHTTP3Connection
			}
		}
		control := c.control
		if control == nil {
			c.mu.Unlock()
			return ErrHTTP3Connection
		}
		nextID := uint64(0)
		if c.hasAcceptedBidi {
			nextID = c.maxAcceptedBidi + 4
		}
		done := make(chan struct{})
		c.goawaySending = true
		c.goawayDone = done
		c.goawayStreamID = nextID
		c.mu.Unlock()

		frame, err := AppendGoAway(nil, nextID)
		if err == nil {
			err = writeQUICStream(ctx, control, frame)
		}
		c.mu.Lock()
		if err == nil {
			c.goawaySent = true
		} else if !c.closed {
			// A partial or canceled write may have exposed an incomplete control
			// frame. Stop the connection so no later control frame follows it.
			c.closed = true
			c.cancel()
		}
		c.goawaySending = false
		close(done)
		c.mu.Unlock()
		if err != nil {
			return err
		}
		c.notifyWriteReady()
		return nil
	}
}

func (c *ServerConn) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.cancel()
	streams := make([]*quic.RecvStream, 0, len(c.activeStreams))
	bodies := make([]*io.PipeReader, 0, len(c.activeBodies))
	cancels := make([]context.CancelFunc, 0, len(c.activeCancels))
	for _, stream := range c.activeStreams {
		streams = append(streams, stream)
	}
	for _, body := range c.activeBodies {
		bodies = append(bodies, body)
	}
	for _, cancel := range c.activeCancels {
		cancels = append(cancels, cancel)
	}
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, body := range bodies {
		_ = body.CloseWithError(context.Canceled)
	}
	for _, stream := range streams {
		stream.Discard(context.Canceled)
	}
}

func (c *ServerConn) PeerSettings() (Settings, bool) {
	if c == nil {
		return Settings{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.settings, c.settingsSeen
}

// SetTLSState updates the request state after QUIC TLS completes.
func (c *ServerConn) SetTLSState(state tls.ConnectionState) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.cfg.TLSState = state
	c.mu.Unlock()
}

func writeQUICStream(ctx context.Context, stream *quic.SendStream, data []byte) error {
	if stream == nil {
		return ErrHTTP3Connection
	}
	n, err := stream.WriteContext(ctx, data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

type responseWriter struct {
	mu               sync.Mutex
	conn             *ServerConn
	send             *quic.SendStream
	streamID         uint64
	header           http.Header
	declaredTrailers map[string]struct{}
	method           string
	status           int
	wroteFinal       bool
	responseBytes    int64
	contentLength    int64
	hasContentLength bool
	maxFrame         int
	maxHeader        int
	frameBuf         []byte
	err              error
}

func newResponseWriter(conn *ServerConn, streamID uint64, send *quic.SendStream, method string, maxFrame, maxHeader int) *responseWriter {
	return &responseWriter{conn: conn, send: send, streamID: streamID, header: make(http.Header), method: method, maxFrame: maxFrame, maxHeader: maxHeader}
}

func (w *responseWriter) setMethod(method string) {
	w.mu.Lock()
	w.method = method
	w.mu.Unlock()
}

func (w *responseWriter) Header() http.Header { return w.header }

func (w *responseWriter) WriteHeader(statusCode int) {
	w.mu.Lock()
	w.writeHeaderLocked(statusCode)
	w.mu.Unlock()
	w.conn.notifyWriteReady()
}

func (w *responseWriter) writeHeaderLocked(statusCode int) {
	if w.err != nil || w.wroteFinal {
		return
	}
	if statusCode < 100 || statusCode > 599 || statusCode == http.StatusSwitchingProtocols {
		w.err = ErrMalformedRequest
		return
	}
	if err := w.writeHeadersLocked(statusCode); err != nil {
		w.err = err
		return
	}
	if statusCode < 200 {
		return
	}
	w.status = statusCode
	w.wroteFinal = true
}

func (w *responseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	if w.err != nil {
		err := w.err
		w.mu.Unlock()
		return 0, err
	}
	if !w.wroteFinal {
		w.writeHeaderLocked(http.StatusOK)
		if w.err != nil {
			err := w.err
			w.mu.Unlock()
			return 0, err
		}
	}
	bodyAllowed := w.bodyAllowedLocked()
	if !bodyAllowed {
		w.mu.Unlock()
		return len(p), nil
	}
	if int64(len(p)) > int64(^uint64(0)>>1)-w.responseBytes ||
		w.hasContentLength && int64(len(p)) > w.contentLength-w.responseBytes {
		w.err = ErrResponseContentLength
		w.mu.Unlock()
		return 0, w.err
	}
	written := 0
	for written < len(p) {
		chunkLen := w.maxFrame
		if remaining := len(p) - written; chunkLen > remaining {
			chunkLen = remaining
		}
		end := written + chunkLen
		frame, err := AppendFrame(w.frameBuf[:0], FrameData, p[written:end])
		if err != nil {
			w.err = err
			w.mu.Unlock()
			return written, err
		}
		if err := writeQUICStream(w.conn.ctx, w.send, frame); err != nil {
			w.err = err
			w.mu.Unlock()
			return written, err
		}
		w.frameBuf = frame[:0]
		w.responseBytes += int64(end - written)
		written = end
	}
	w.mu.Unlock()
	w.conn.notifyWriteReady()
	return written, nil
}

func (w *responseWriter) Flush() {
	w.mu.Lock()
	if !w.wroteFinal && w.err == nil {
		w.writeHeaderLocked(http.StatusOK)
	}
	w.mu.Unlock()
	w.conn.notifyWriteReady()
}

func (w *responseWriter) writeHeadersLocked(status int) error {
	w.hasContentLength = false
	w.contentLength = 0
	tunnelResponse := w.method == http.MethodConnect && status >= 200 && status < 300
	if status >= 200 && !tunnelResponse {
		for _, trailerSpec := range w.header.Values("Trailer") {
			for _, part := range strings.Split(trailerSpec, ",") {
				name := strings.ToLower(strings.TrimSpace(part))
				if name == "" {
					continue
				}
				if w.declaredTrailers == nil {
					w.declaredTrailers = make(map[string]struct{})
				}
				w.declaredTrailers[name] = struct{}{}
			}
		}
	}
	fields := make([]Field, 0, 1+len(w.header))
	fields = append(fields, Field{Name: ":status", Value: strconv.Itoa(status)})
	for name, values := range w.header {
		if strings.HasPrefix(name, http.TrailerPrefix) {
			continue
		}
		name = strings.ToLower(name)
		if !validQPACKName(name) || name[0] == ':' {
			return ErrMalformedRequest
		}
		if name == "trailer" && tunnelResponse {
			continue
		}
		if name == "content-length" && (status < 200 || status == http.StatusNoContent || status == http.StatusResetContent ||
			w.method == http.MethodConnect && status >= 200 && status < 300) {
			continue
		}
		if name == "content-length" {
			for _, value := range values {
				length, err := parseContentLength(value)
				if err != nil || w.hasContentLength && w.contentLength != length {
					return ErrResponseContentLength
				}
				w.contentLength, w.hasContentLength = length, true
			}
		}
		if _, declared := w.declaredTrailers[name]; declared {
			continue
		}
		switch name {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade", "te":
			continue
		}
		for _, value := range values {
			if !validFieldValue(value) {
				return ErrMalformedRequest
			}
			fields = append(fields, Field{Name: name, Value: value})
		}
	}
	return w.conn.writeResponseFields(w.streamID, w.send, fields, w.maxHeader)
}

func (w *responseWriter) writeTrailersLocked() error {
	if len(w.header) == 0 {
		return nil
	}
	var fields []Field
	for rawName, values := range w.header {
		var name string
		if strings.HasPrefix(rawName, http.TrailerPrefix) {
			name = strings.ToLower(strings.TrimPrefix(rawName, http.TrailerPrefix))
		} else {
			lower := strings.ToLower(rawName)
			if _, declared := w.declaredTrailers[lower]; !declared {
				continue
			}
			name = lower
		}
		if !validQPACKName(name) || name[0] == ':' || isForbiddenTrailerName(name) {
			return ErrMalformedRequest
		}
		for _, value := range values {
			if !validFieldValue(value) {
				return ErrMalformedRequest
			}
			fields = append(fields, Field{Name: name, Value: value})
		}
	}
	if len(fields) == 0 {
		return nil
	}
	return w.conn.writeResponseFields(w.streamID, w.send, fields, w.maxHeader)
}

func isForbiddenTrailerName(name string) bool {
	switch name {
	case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade",
		"te", "content-length", "host", "trailer":
		return true
	default:
		return false
	}
}

func (w *responseWriter) finish() error {
	w.mu.Lock()
	if !w.wroteFinal && w.err == nil {
		w.writeHeaderLocked(http.StatusOK)
	}
	tunnelResponse := w.method == http.MethodConnect && w.status >= 200 && w.status < 300
	bodyAllowed := w.bodyAllowedLocked()
	if w.err == nil && w.wroteFinal && bodyAllowed && w.hasContentLength && w.responseBytes != w.contentLength {
		w.err = ErrResponseContentLength
	}
	if w.err == nil && w.wroteFinal && bodyAllowed && !tunnelResponse {
		if trailerErr := w.writeTrailersLocked(); trailerErr != nil {
			w.err = trailerErr
		}
	}
	err := w.err
	w.mu.Unlock()
	if err == nil {
		err = w.send.CloseWrite()
	} else {
		_ = w.send.Abort(ErrorCodeFor(err))
	}
	w.conn.notifyWriteReady()
	return err
}

func (w *responseWriter) bodyAllowedLocked() bool {
	if w.method == http.MethodConnect && w.status >= 200 && w.status < 300 {
		return true
	}
	return w.method != http.MethodHead && w.status != http.StatusNoContent &&
		w.status != http.StatusResetContent && w.status != http.StatusNotModified && w.status >= 200
}

func (w *responseWriter) Unwrap() http.ResponseWriter { return w }

var _ http.ResponseWriter = (*responseWriter)(nil)
var _ http.Flusher = (*responseWriter)(nil)

func handlerDoneIsClosed(done <-chan struct{}) bool {
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}
