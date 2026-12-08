package quic

import (
	"context"
	"errors"
	"io"
	"sync"
)

// DefaultMaxStreamFramePayload nearly fills the scheduler's 1120-byte frame
// budget at the QUIC base datagram size while leaving room for maximum-width
// stream ID, offset, and length varints.
const DefaultMaxStreamFramePayload = 1100

var (
	ErrSendFlowControl  = errors.New("quic: send flow-control limit reached")
	ErrSendStreamClosed = errors.New("quic: send stream is closed")
)

// SendFlowController enforces the connection-level cumulative MAX_DATA limit.
// Reservations count newly assigned stream offsets once; retransmission does
// not consume additional flow-control credit.
type SendFlowController struct {
	mu      sync.Mutex
	maximum uint64
	used    uint64
	changed chan struct{}
}

func NewSendFlowController(maximum uint64) (*SendFlowController, error) {
	if maximum > MaxVarint {
		return nil, ErrTransportParameter
	}
	return &SendFlowController{maximum: maximum, changed: make(chan struct{})}, nil
}

// SetMaximum applies a peer MAX_DATA update. The cumulative limit never falls.
func (f *SendFlowController) SetMaximum(maximum uint64) error {
	if f == nil || maximum > MaxVarint {
		return ErrTransportParameter
	}
	f.mu.Lock()
	if maximum > f.maximum {
		f.maximum = maximum
		close(f.changed)
		f.changed = make(chan struct{})
	}
	f.mu.Unlock()
	return nil
}

func (f *SendFlowController) changedChannel() <-chan struct{} {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	changed := f.changed
	f.mu.Unlock()
	return changed
}

func (f *SendFlowController) Available() uint64 {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.used >= f.maximum {
		return 0
	}
	return f.maximum - f.used
}

func (f *SendFlowController) Used() uint64 {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.used
}

func (f *SendFlowController) reserveUpTo(want uint64) uint64 {
	if f == nil || want == 0 {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.used >= f.maximum {
		return 0
	}
	available := f.maximum - f.used
	if want > available {
		want = available
	}
	f.used += want
	return want
}

func (f *SendFlowController) refundUnsent(n uint64) {
	if f == nil || n == 0 {
		return
	}
	f.mu.Lock()
	if n <= f.used {
		f.used -= n
	}
	f.mu.Unlock()
}

// SendStream assigns new stream offsets under stream and connection flow
// control, then stores encoded STREAM frames in a bounded reliable queue.
// Packetization and UDP writes are performed by the connection event loop.
type SendStream struct {
	mu              sync.Mutex
	streamID        uint64
	offset          uint64
	maxOffset       uint64
	maxFramePayload int
	flow            *SendFlowController
	queue           *ReliableFrameQueue
	writeClosed     bool
	changed         chan struct{}
}

func NewSendStream(streamID, maxOffset uint64, maxFramePayload int, flow *SendFlowController, queue *ReliableFrameQueue) (*SendStream, error) {
	if streamID > MaxVarint || maxOffset > MaxVarint || flow == nil || queue == nil {
		return nil, ErrMalformedFrame
	}
	if maxFramePayload <= 0 || maxFramePayload > DefaultMaxStreamFramePayload {
		maxFramePayload = DefaultMaxStreamFramePayload
	}
	return &SendStream{
		streamID: streamID, maxOffset: maxOffset,
		maxFramePayload: maxFramePayload, flow: flow, queue: queue, changed: make(chan struct{}),
	}, nil
}

// SetMaxOffset applies MAX_STREAM_DATA. Stream credit is an absolute offset
// and can only increase.
func (s *SendStream) SetMaxOffset(maximum uint64) error {
	if s == nil || maximum > MaxVarint {
		return ErrTransportParameter
	}
	s.mu.Lock()
	if maximum > s.maxOffset {
		s.maxOffset = maximum
		s.signalLocked()
	}
	s.mu.Unlock()
	return nil
}

func (s *SendStream) changedChannel() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	changed := s.changed
	s.mu.Unlock()
	return changed
}

func (s *SendStream) Offset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offset
}

func (s *SendStream) MaxOffset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxOffset
}

// Closed reports whether the send half has been closed or aborted.
func (s *SendStream) Closed() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeClosed
}

func (s *SendStream) Write(p []byte) (int, error) {
	if s == nil {
		return 0, ErrSendStreamClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeClosed {
		return 0, ErrSendStreamClosed
	}
	written := 0
	for written < len(p) {
		streamCredit := s.maxOffset - s.offset
		connectionCredit := s.flow.Available()
		if streamCredit == 0 || connectionCredit == 0 {
			return written, ErrSendFlowControl
		}
		chunk := len(p) - written
		if chunk > s.maxFramePayload {
			chunk = s.maxFramePayload
		}
		if uint64(chunk) > streamCredit {
			chunk = int(streamCredit)
		}
		if uint64(chunk) > connectionCredit {
			chunk = int(connectionCredit)
		}
		reserved := s.flow.reserveUpTo(uint64(chunk))
		if reserved == 0 {
			return written, ErrSendFlowControl
		}
		chunk = int(reserved)
		frame, err := AppendStreamFrame(nil, s.streamID, s.offset, false, p[written:written+chunk])
		if err != nil {
			s.flow.refundUnsent(reserved)
			if written == 0 {
				return 0, err
			}
			return written, err
		}
		if _, err := s.queue.enqueueOwned(frame); err != nil {
			s.flow.refundUnsent(reserved)
			if written == 0 {
				return 0, err
			}
			return written, err
		}
		s.offset += reserved
		written += chunk
	}
	return written, nil
}

// CloseWrite queues a FIN at the current final size. It is idempotent only
// after the first FIN has been successfully queued.
func (s *SendStream) CloseWrite() error {
	if s == nil {
		return ErrSendStreamClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeClosed {
		return nil
	}
	frame, err := AppendStreamFrame(nil, s.streamID, s.offset, true, nil)
	if err != nil {
		return err
	}
	if _, err := s.queue.Enqueue(frame); err != nil {
		return err
	}
	s.writeClosed = true
	s.signalLocked()
	return nil
}

// Abort stops the send half and queues RESET_STREAM with its current final
// size. The logical frame is retransmitted through the reliable frame queue.
func (s *SendStream) Abort(errorCode uint64) error {
	if s == nil || errorCode > MaxVarint {
		return ErrMalformedFrame
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeClosed {
		return nil
	}
	wire, err := AppendFrameVarints(nil, uint64(FrameResetStream), s.streamID, errorCode, s.offset)
	if err != nil {
		return err
	}
	if _, err := s.queue.Enqueue(wire); err != nil {
		return err
	}
	s.writeClosed = true
	s.signalLocked()
	return nil
}

// WriteContext waits for stream/connection flow-control credit and reliable
// queue capacity instead of returning a short write when those temporary
// limits are reached. Context cancellation stops the wait.
func (s *SendStream) WriteContext(ctx context.Context, p []byte) (int, error) {
	if s == nil {
		return 0, ErrSendStreamClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	written := 0
	for written < len(p) {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		n, err := s.Write(p[written:])
		written += n
		if err == nil {
			continue
		}
		if !errors.Is(err, ErrSendFlowControl) && !errors.Is(err, ErrReliableQueueFull) {
			return written, err
		}
		streamChanged := s.changedChannel()
		flowChanged := s.flow.changedChannel()
		queueChanged := s.queue.changedChannel()
		// Retry after observing all three generations to avoid missing a credit
		// or ACK that arrived between Write returning and channel capture.
		n, retryErr := s.Write(p[written:])
		written += n
		if retryErr == nil {
			continue
		}
		if !errors.Is(retryErr, ErrSendFlowControl) && !errors.Is(retryErr, ErrReliableQueueFull) {
			return written, retryErr
		}
		select {
		case <-ctx.Done():
			return written, ctx.Err()
		case <-streamChanged:
		case <-flowChanged:
		case <-queueChanged:
		}
	}
	return written, nil
}

func (s *SendStream) signalLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

var _ io.Writer = (*SendStream)(nil)
