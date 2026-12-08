package quic

import (
	"bytes"
	"errors"
	"io"
	"sort"
	"sync"
)

var (
	ErrStreamFlowControl  = errors.New("quic: stream flow control limit exceeded")
	ErrStreamFinalSize    = errors.New("quic: inconsistent stream final size")
	ErrStreamBufferLimit  = errors.New("quic: stream receive buffer limit exceeded")
	ErrStreamDataConflict = errors.New("quic: conflicting overlapping stream data")
)

const maxRecvSegmentsPerStream = 4096
const maxRecvSegmentsPerConnection = 16384

type StreamResetError struct{ Code uint64 }

func (e StreamResetError) Error() string { return "quic: peer reset stream" }

type streamSegment struct {
	offset uint64
	data   []byte
}

// RecvBufferBudget bounds queued stream bytes and sparse segment metadata
// across one connection. QUIC flow control bounds offsets, but a peer can
// spread sparse data across many streams while gaps remain open.
type RecvBufferBudget struct {
	mu              sync.Mutex
	maximum         int
	buffered        int
	maxSegments     int
	bufferedSegment int
}

func NewRecvBufferBudget(maximum int) *RecvBufferBudget {
	if maximum <= 0 {
		maximum = 4 << 20
	}
	return &RecvBufferBudget{maximum: maximum, maxSegments: maxRecvSegmentsPerConnection}
}

func (b *RecvBufferBudget) reserve(n, segments int) bool {
	if n < 0 || segments < 0 {
		return false
	}
	if b == nil || n == 0 && segments == 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.maximum-b.buffered || segments > b.maxSegments-b.bufferedSegment {
		return false
	}
	b.buffered += n
	b.bufferedSegment += segments
	return true
}

func (b *RecvBufferBudget) release(n, segments int) {
	if b == nil || n <= 0 && segments <= 0 {
		return
	}
	b.mu.Lock()
	if n <= b.buffered {
		b.buffered -= n
	} else {
		// Keep accounting conservative if an internal invariant is violated.
		b.buffered = 0
	}
	if segments <= b.bufferedSegment {
		b.bufferedSegment -= segments
	} else {
		b.bufferedSegment = 0
	}
	b.mu.Unlock()
}

func (b *RecvBufferBudget) Buffered() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffered
}

// RecvStream reorders QUIC STREAM data and exposes an io.Reader. Its resident
// data is bounded independently from the stream's flow-control offset.
type RecvStream struct {
	mu           sync.Mutex
	changed      chan struct{}
	segments     []streamSegment
	readOffset   uint64
	highestRecv  uint64
	maxOffset    uint64
	finalSize    uint64
	hasFinalSize bool
	resetApplied bool
	stopped      bool
	buffered     int
	maxBuffered  int
	maxSegments  int
	budget       *RecvBufferBudget
	readErr      error
	onRead       func(int, uint64)
}

func NewRecvStream(maxOffset uint64, maxBuffered int) *RecvStream {
	return NewRecvStreamWithBudget(maxOffset, maxBuffered, nil)
}

// NewRecvStreamWithBudget creates a stream with both a per-stream cap and an
// optional connection-wide cap. The shared budget is charged only for unique,
// unread bytes and is released as the application reads them.
func NewRecvStreamWithBudget(maxOffset uint64, maxBuffered int, budget *RecvBufferBudget) *RecvStream {
	if maxBuffered <= 0 {
		maxBuffered = 1 << 20
	}
	return &RecvStream{
		changed: make(chan struct{}), maxOffset: maxOffset, maxBuffered: maxBuffered,
		maxSegments: maxRecvSegmentsPerStream, budget: budget,
	}
}

// SetMaxOffset increases the receive limit when flow-control credit is sent.
// The limit never moves backward.
func (s *RecvStream) SetMaxOffset(max uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if max > s.maxOffset {
		s.maxOffset = max
		s.signalLocked()
	}
	s.mu.Unlock()
}

func (s *RecvStream) MaxOffset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxOffset
}

func (s *RecvStream) ReadOffset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readOffset
}

// HighestReceivedOffset returns the largest offset accepted so far, including
// offsets declared by a zero-length FIN. QUIC connection flow control accounts
// each stream's highest received offset, rather than the number of unique
// payload bytes retained in memory.
func (s *RecvStream) HighestReceivedOffset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.highestRecv
}

func (s *RecvStream) ResetApplied() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resetApplied
}

func (s *RecvStream) Stopped() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

func (s *RecvStream) Finished() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasFinalSize && s.readOffset == s.finalSize
}

func (s *RecvStream) FinalSizeKnown() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasFinalSize || s.resetApplied
}

// Insert adds a received STREAM frame. Overlapping bytes are compared, so a
// conflicting retransmission cannot silently change the request body.
func (s *RecvStream) Insert(offset uint64, data []byte, fin bool) error {
	if s == nil {
		return ErrMalformedFrame
	}
	if offset > MaxVarint || uint64(len(data)) > MaxVarint-offset {
		return ErrMalformedFrame
	}
	end := offset + uint64(len(data))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readErr != nil && !s.stopped {
		return s.readErr
	}
	if end > s.maxOffset {
		return ErrStreamFlowControl
	}
	if s.hasFinalSize && end > s.finalSize {
		return ErrStreamFinalSize
	}
	commitFinalSize := false
	if fin {
		if s.hasFinalSize && s.finalSize != end {
			return ErrStreamFinalSize
		}
		if end < s.readOffset || end < s.highestRecv {
			return ErrStreamFinalSize
		}
		for _, segment := range s.segments {
			if segment.offset+uint64(len(segment.data)) > end {
				return ErrStreamFinalSize
			}
		}
		commitFinalSize = !s.hasFinalSize
	}
	if s.stopped {
		if end > s.highestRecv {
			s.highestRecv = end
		}
		if commitFinalSize {
			s.finalSize, s.hasFinalSize = end, true
		}
		s.signalLocked()
		return nil
	}
	if len(data) == 0 {
		if end > s.highestRecv {
			s.highestRecv = end
		}
		if commitFinalSize {
			s.finalSize, s.hasFinalSize = end, true
		}
		s.signalLocked()
		return nil
	}
	start := offset
	if start < s.readOffset {
		drop := s.readOffset - start
		if drop >= uint64(len(data)) {
			if end > s.highestRecv {
				s.highestRecv = end
			}
			if commitFinalSize {
				s.finalSize, s.hasFinalSize = end, true
			}
			s.signalLocked()
			return nil
		}
		data = data[int(drop):]
		start = s.readOffset
	}
	end = start + uint64(len(data))
	if end > s.maxOffset {
		return ErrStreamFlowControl
	}
	// Compute only the uncovered parts of this frame. Existing queued data is
	// ordered and non-overlapping, making both duplicate checks and insertion
	// linear in the number of fragments rather than in the stream offset.
	parts := make([]streamSegment, 0, 2)
	cursor := start
	for _, old := range s.segments {
		oldEnd := old.offset + uint64(len(old.data))
		if oldEnd <= cursor {
			continue
		}
		if old.offset >= end {
			break
		}
		if old.offset > cursor {
			partEnd := old.offset
			if partEnd > end {
				partEnd = end
			}
			parts = append(parts, streamSegment{offset: cursor, data: data[int(cursor-start):int(partEnd-start)]})
			cursor = partEnd
		}
		if cursor < end && oldEnd > cursor {
			overlapStart := cursor
			if overlapStart < old.offset {
				overlapStart = old.offset
			}
			overlapEnd := oldEnd
			if overlapEnd > end {
				overlapEnd = end
			}
			if overlapStart < overlapEnd {
				newPart := data[int(overlapStart-start):int(overlapEnd-start)]
				oldPart := old.data[int(overlapStart-old.offset):int(overlapEnd-old.offset)]
				if !bytes.Equal(newPart, oldPart) {
					return ErrStreamDataConflict
				}
				if overlapEnd > cursor {
					cursor = overlapEnd
				}
			}
		}
	}
	if cursor < end {
		parts = append(parts, streamSegment{offset: cursor, data: data[int(cursor-start):]})
	}
	added := 0
	for _, part := range parts {
		added += len(part.data)
	}
	if added > s.maxBuffered-s.buffered {
		return ErrStreamBufferLimit
	}
	oldSegmentCount := len(s.segments)
	mergedCount := mergedReceiveSegmentCount(s.segments, parts)
	if mergedCount > s.maxSegments {
		return ErrStreamBufferLimit
	}
	additionalSegments := mergedCount - oldSegmentCount
	if additionalSegments < 0 {
		additionalSegments = 0
	}
	if !s.budget.reserve(added, additionalSegments) {
		return ErrStreamBufferLimit
	}
	if added == 0 {
		if end > s.highestRecv {
			s.highestRecv = end
		}
		if commitFinalSize {
			s.finalSize, s.hasFinalSize = end, true
		}
		s.signalLocked()
		return nil
	}
	if len(parts) == 1 && len(s.segments) != 0 {
		last := &s.segments[len(s.segments)-1]
		lastEnd := last.offset + uint64(len(last.data))
		if lastEnd == parts[0].offset {
			// The usual in-order receive path can extend its final segment
			// directly, avoiding a temporary fragment allocation and copy.
			last.data = append(last.data, parts[0].data...)
			s.buffered += added
			if end > s.highestRecv {
				s.highestRecv = end
			}
			if commitFinalSize {
				s.finalSize, s.hasFinalSize = end, true
			}
			s.signalLocked()
			return nil
		}
	}
	// Payload fragments still alias the decrypted packet buffer. Allocate owned
	// storage only after overlap validation and all receive budgets accept them.
	for i := range parts {
		parts[i].data = append([]byte(nil), parts[i].data...)
	}
	s.segments = append(s.segments, parts...)
	s.sortAndMergeLocked(oldSegmentCount)
	if mergedCount < oldSegmentCount {
		s.budget.release(0, oldSegmentCount-mergedCount)
	}
	s.buffered += added
	if end > s.highestRecv {
		s.highestRecv = end
	}
	if commitFinalSize {
		s.finalSize, s.hasFinalSize = end, true
	}
	s.signalLocked()
	return nil
}

func mergedReceiveSegmentCount(existing, additions []streamSegment) int {
	i, j, count := 0, 0, 0
	var mergedEnd uint64
	for i < len(existing) || j < len(additions) {
		var segment streamSegment
		if j >= len(additions) || i < len(existing) && existing[i].offset <= additions[j].offset {
			segment = existing[i]
			i++
		} else {
			segment = additions[j]
			j++
		}
		end := segment.offset + uint64(len(segment.data))
		if count == 0 || segment.offset > mergedEnd {
			count++
			mergedEnd = end
		} else if end > mergedEnd {
			mergedEnd = end
		}
	}
	return count
}

func (s *RecvStream) sortAndMergeLocked(existingCount int) {
	if existingCount > 0 && existingCount < len(s.segments) &&
		s.segments[existingCount-1].offset > s.segments[existingCount].offset {
		sort.Slice(s.segments, func(i, j int) bool { return s.segments[i].offset < s.segments[j].offset })
	}
	if len(s.segments) < 2 {
		return
	}
	write := 0
	for read := 1; read < len(s.segments); read++ {
		prev := &s.segments[write]
		current := s.segments[read]
		prevEnd := prev.offset + uint64(len(prev.data))
		if prevEnd == current.offset {
			prev.data = append(prev.data, current.data...)
			continue
		}
		write++
		s.segments[write] = current
	}
	clear(s.segments[write+1:])
	s.segments = s.segments[:write+1]
	if cap(s.segments) > 16 && cap(s.segments) > 2*len(s.segments) {
		compacted := make([]streamSegment, len(s.segments))
		copy(compacted, s.segments)
		s.segments = compacted
	}
}

func (s *RecvStream) Read(p []byte) (int, error) {
	if s == nil {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		s.mu.Lock()
		if len(s.segments) > 0 && s.segments[0].offset == s.readOffset {
			segment := &s.segments[0]
			n := copy(p, segment.data)
			segment.offset += uint64(n)
			segment.data = segment.data[n:]
			s.readOffset += uint64(n)
			readOffset := s.readOffset
			s.buffered -= n
			releasedSegments := 0
			if len(segment.data) == 0 {
				*segment = streamSegment{}
				s.segments = s.segments[1:]
				if len(s.segments) == 0 {
					s.segments = nil
				}
				releasedSegments = 1
			}
			s.budget.release(n, releasedSegments)
			s.signalLocked()
			s.mu.Unlock()
			if s.onRead != nil {
				s.onRead(n, readOffset)
			}
			return n, nil
		}
		if s.readErr != nil {
			err := s.readErr
			s.mu.Unlock()
			return 0, err
		}
		if s.hasFinalSize && s.readOffset == s.finalSize {
			s.mu.Unlock()
			return 0, io.EOF
		}
		changed := s.changed
		s.mu.Unlock()
		<-changed
	}
}

// Discard releases all queued receive memory and wakes blocked readers. It is
// useful when the owning request or QUIC stream is cancelled before EOF.
func (s *RecvStream) Discard(err error) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if err == nil {
		err = io.EOF
	}
	released := s.buffered
	releasedSegments := len(s.segments)
	s.buffered = 0
	s.segments = nil
	s.readErr = err
	s.budget.release(released, releasedSegments)
	s.signalLocked()
	s.mu.Unlock()
}

// StopReading releases queued data and preserves stream accounting while
// continuing to validate final size for subsequent peer frames.
func (s *RecvStream) StopReading(err error) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if err == nil {
		err = io.ErrClosedPipe
	}
	released := s.buffered
	releasedSegments := len(s.segments)
	s.buffered = 0
	s.segments = nil
	s.stopped = true
	s.readErr = err
	s.budget.release(released, releasedSegments)
	s.signalLocked()
	s.mu.Unlock()
}

// Reset records a peer RESET_STREAM final size, releases queued payload, and
// wakes readers with a typed reset error. The final size still contributes to
// connection-level QUIC flow control even though the application discards it.
func (s *RecvStream) Reset(finalSize, errorCode uint64) error {
	if s == nil || finalSize > MaxVarint {
		return ErrMalformedFrame
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if finalSize > s.maxOffset {
		return ErrStreamFlowControl
	}
	if finalSize < s.highestRecv || finalSize < s.readOffset || s.hasFinalSize && finalSize != s.finalSize {
		return ErrStreamFinalSize
	}
	if s.resetApplied {
		return nil
	}
	released := s.buffered
	releasedSegments := len(s.segments)
	s.buffered = 0
	s.segments = nil
	s.highestRecv = finalSize
	s.finalSize = finalSize
	s.hasFinalSize = true
	s.resetApplied = true
	s.readErr = StreamResetError{Code: errorCode}
	s.budget.release(released, releasedSegments)
	s.signalLocked()
	return nil
}

func (s *RecvStream) CloseWithError(err error) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if err == nil {
		err = io.EOF
	}
	s.readErr = err
	s.signalLocked()
	s.mu.Unlock()
}

func (s *RecvStream) signalLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}
