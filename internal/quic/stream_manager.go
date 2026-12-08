package quic

import (
	"errors"
	"io"
	"sort"
	"sync"
)

var (
	ErrConnectionFlowControl = errors.New("quic: connection flow control limit exceeded")
	ErrStreamLimit           = errors.New("quic: peer stream limit exceeded")
	ErrStreamState           = errors.New("quic: invalid stream state")
)

type streamNumberRange struct {
	first uint64
	last  uint64
}

// StreamManagerConfig contains the limits advertised by this endpoint and the
// role needed to validate stream IDs. Stream limits are counts, not stream IDs.
type StreamManagerConfig struct {
	IsClient                       bool
	InitialMaxData                 uint64
	InitialMaxStreamDataBidiLocal  uint64
	InitialMaxStreamDataBidiRemote uint64
	InitialMaxStreamDataUni        uint64
	InitialMaxStreamsBidi          uint64
	InitialMaxStreamsUni           uint64
	MaxBufferedPerStream           int
	MaxBufferedConnection          int
	MaxTrackedStreams              int
}

// StreamManager validates incoming stream frames, enforces connection and
// stream-count flow control, and creates receive streams lazily. Its shared
// byte budget bounds aggregate out-of-order data across all streams.
type StreamManager struct {
	mu sync.Mutex

	localInitiator       uint64
	maxData              uint64
	initialStreamsBidi   uint64
	initialStreamsUni    uint64
	maxStreamsBidi       uint64
	maxStreamsUni        uint64
	bidiLocal            uint64
	bidiRemote           uint64
	uni                  uint64
	maxBufferedPerStream int
	maxTrackedStreams    int
	connectionWindow     uint64
	closed               error

	receivedData          uint64
	consumedData          uint64
	streams               map[uint64]*RecvStream
	streamWindows         map[uint64]uint64
	consumedOffsets       map[uint64]uint64
	budget                *RecvBufferBudget
	pendingMaxData        bool
	pendingMaxStreamsBidi bool
	pendingMaxStreamsUni  bool
	pendingStreamData     map[uint64]uint64

	// Bounded retirement tracking for peer-initiated streams.
	contiguousBidi     uint64
	contiguousUni      uint64
	retiredAboveBidi   []streamNumberRange
	retiredAboveUni    []streamNumberRange
	retiredBidiPending uint64
	retiredUniPending  uint64
}

func NewStreamManager(config StreamManagerConfig) (*StreamManager, error) {
	if config.InitialMaxStreamsBidi > 1<<60 || config.InitialMaxStreamsUni > 1<<60 ||
		config.InitialMaxData > MaxVarint || config.InitialMaxStreamDataBidiLocal > MaxVarint ||
		config.InitialMaxStreamDataBidiRemote > MaxVarint || config.InitialMaxStreamDataUni > MaxVarint {
		return nil, ErrTransportParameter
	}
	if config.MaxBufferedPerStream <= 0 {
		config.MaxBufferedPerStream = 1 << 20
	}
	if config.MaxTrackedStreams <= 0 {
		config.MaxTrackedStreams = 4096
	}
	if config.MaxTrackedStreams > 1<<20 {
		return nil, ErrTransportParameter
	}
	localInitiator := uint64(1)
	if config.IsClient {
		localInitiator = 0
	}
	return &StreamManager{
		localInitiator:       localInitiator,
		maxData:              config.InitialMaxData,
		initialStreamsBidi:   config.InitialMaxStreamsBidi,
		initialStreamsUni:    config.InitialMaxStreamsUni,
		maxStreamsBidi:       config.InitialMaxStreamsBidi,
		maxStreamsUni:        config.InitialMaxStreamsUni,
		bidiLocal:            config.InitialMaxStreamDataBidiLocal,
		bidiRemote:           config.InitialMaxStreamDataBidiRemote,
		uni:                  config.InitialMaxStreamDataUni,
		maxBufferedPerStream: config.MaxBufferedPerStream,
		maxTrackedStreams:    config.MaxTrackedStreams,
		connectionWindow:     config.InitialMaxData,
		streams:              make(map[uint64]*RecvStream),
		streamWindows:        make(map[uint64]uint64),
		consumedOffsets:      make(map[uint64]uint64),
		budget:               NewRecvBufferBudget(config.MaxBufferedConnection),
		pendingStreamData:    make(map[uint64]uint64),
	}, nil
}

// RegisterLocalBidirectional records a locally initiated bidirectional stream
// before any peer data is accepted on it. Locally initiated unidirectional
// streams are intentionally not receive-capable.
func (m *StreamManager) RegisterLocalBidirectional(streamID uint64) (*RecvStream, error) {
	if m == nil || streamID > MaxVarint || streamID&0x03 != m.localInitiator {
		return nil, ErrStreamState
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return nil, m.closed
	}
	if streamID>>2 >= 1<<60 || m.streams[streamID] != nil {
		return nil, ErrStreamState
	}
	if len(m.streams) >= m.maxTrackedStreams {
		return nil, ErrStreamLimit
	}
	stream := m.newStreamLocked(streamID, m.bidiLocal)
	m.trackStreamLocked(streamID, stream, m.bidiLocal)
	return stream, nil
}

// OpenPeerBidirectional admits a peer-initiated bidirectional stream when a
// frame for its sending half (MAX_STREAM_DATA or STOP_SENDING) arrives before
// any frame for its receiving half. A nil stream means the ID was already
// retired and the late frame can be ignored.
func (m *StreamManager) OpenPeerBidirectional(streamID uint64) (*RecvStream, error) {
	if m == nil || streamID > MaxVarint || streamID&2 != 0 || streamID&1 == m.localInitiator {
		return nil, ErrStreamState
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return nil, m.closed
	}
	if stream := m.streams[streamID]; stream != nil {
		return stream, nil
	}
	if m.isRetiredLocked(streamID) {
		return nil, nil
	}
	streamNumber := (streamID >> 2) + 1
	if streamNumber > m.maxStreamsBidi {
		return nil, ErrStreamLimit
	}
	if len(m.streams) >= m.maxTrackedStreams {
		return nil, ErrStreamLimit
	}
	stream := m.newStreamLocked(streamID, m.bidiRemote)
	m.trackStreamLocked(streamID, stream, m.bidiRemote)
	return stream, nil
}

func (m *StreamManager) newStreamLocked(streamID, receiveLimit uint64) *RecvStream {
	stream := NewRecvStreamWithBudget(receiveLimit, m.maxBufferedPerStream, m.budget)
	stream.onRead = func(n int, readOffset uint64) {
		m.streamConsumed(streamID, stream, uint64(n), readOffset)
	}
	return stream
}

func (m *StreamManager) trackStreamLocked(streamID uint64, stream *RecvStream, receiveLimit uint64) {
	m.streams[streamID] = stream
	m.streamWindows[streamID] = receiveLimit
	if _, exists := m.consumedOffsets[streamID]; !exists {
		m.consumedOffsets[streamID] = 0
	}
}

// HandleStreamFrame validates and admits an incoming QUIC STREAM frame. The
// returned stream can be read concurrently after this method returns.
func (m *StreamManager) HandleStreamFrame(frame Frame) (*RecvStream, error) {
	if m == nil || frame.Type < uint64(FrameStream) || frame.Type > uint64(FrameStream)+7 ||
		frame.StreamID > MaxVarint || frame.Offset > MaxVarint || uint64(len(frame.Data)) > MaxVarint-frame.Offset {
		return nil, ErrMalformedFrame
	}
	streamEnd := frame.Offset + uint64(len(frame.Data))
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return nil, m.closed
	}

	stream := m.streams[frame.StreamID]
	if stream == nil {
		if m.isRetiredLocked(frame.StreamID) {
			return nil, nil
		}
		initiator := frame.StreamID & 1
		unidirectional := frame.StreamID&2 != 0
		if initiator == m.localInitiator {
			// A peer can only send on a locally initiated stream after the local
			// endpoint created it, and never on a locally initiated uni stream.
			return nil, ErrStreamState
		}
		streamNumber := (frame.StreamID >> 2) + 1
		var receiveLimit uint64
		if unidirectional {
			if streamNumber > m.maxStreamsUni {
				return nil, ErrStreamLimit
			}
			receiveLimit = m.uni
		} else {
			if streamNumber > m.maxStreamsBidi {
				return nil, ErrStreamLimit
			}
			receiveLimit = m.bidiRemote
		}
		if len(m.streams) >= m.maxTrackedStreams {
			return nil, ErrStreamLimit
		}
		stream = m.newStreamLocked(frame.StreamID, receiveLimit)
	}

	highest := stream.HighestReceivedOffset()
	newHighest := highest
	if streamEnd > newHighest {
		newHighest = streamEnd
	}
	delta := newHighest - highest
	if delta > m.maxData-m.receivedData {
		return nil, ErrConnectionFlowControl
	}
	if err := stream.Insert(frame.Offset, frame.Data, frame.Fin); err != nil {
		return nil, err
	}
	if m.streams[frame.StreamID] == nil {
		m.trackStreamLocked(frame.StreamID, stream, stream.MaxOffset())
	}
	m.receivedData += delta
	if stream.Stopped() && delta > 0 {
		m.consumedOffsets[frame.StreamID] += delta
		m.connectionConsumedLocked(delta)
	}
	return stream, nil
}

// HandleResetStream applies an incoming RESET_STREAM, including its final-size
// contribution to both stream and connection flow control.
func (m *StreamManager) HandleResetStream(streamID, finalSize, errorCode uint64) (*RecvStream, error) {
	if m == nil || streamID > MaxVarint || finalSize > MaxVarint {
		return nil, ErrMalformedFrame
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return nil, m.closed
	}

	stream := m.streams[streamID]
	if stream == nil {
		if m.isRetiredLocked(streamID) {
			return nil, nil
		}
		initiator := streamID & 1
		unidirectional := streamID&2 != 0
		if initiator == m.localInitiator {
			return nil, ErrStreamState
		}
		streamNumber := (streamID >> 2) + 1
		var receiveLimit uint64
		if unidirectional {
			if streamNumber > m.maxStreamsUni {
				return nil, ErrStreamLimit
			}
			receiveLimit = m.uni
		} else {
			if streamNumber > m.maxStreamsBidi {
				return nil, ErrStreamLimit
			}
			receiveLimit = m.bidiRemote
		}
		if len(m.streams) >= m.maxTrackedStreams {
			return nil, ErrStreamLimit
		}
		stream = m.newStreamLocked(streamID, receiveLimit)
	}

	highest := stream.HighestReceivedOffset()
	newHighest := highest
	if finalSize > newHighest {
		newHighest = finalSize
	}
	delta := newHighest - highest
	if delta > m.maxData-m.receivedData {
		return nil, ErrConnectionFlowControl
	}
	consumedOffset := m.consumedOffsets[streamID]
	wasReset := stream.ResetApplied()
	if err := stream.Reset(finalSize, errorCode); err != nil {
		return nil, err
	}
	if m.streams[streamID] == nil {
		m.trackStreamLocked(streamID, stream, stream.MaxOffset())
	}
	delete(m.pendingStreamData, streamID)
	if !wasReset && finalSize > consumedOffset {
		m.consumedOffsets[streamID] = finalSize
		m.connectionConsumedLocked(finalSize - consumedOffset)
	}
	m.receivedData += delta
	return stream, nil
}

// StopReading abandons the application reader for one stream while preserving
// final-size and connection flow-control accounting for packets still in flight.
func (m *StreamManager) StopReading(streamID uint64, err error) error {
	if m == nil {
		return ErrStreamState
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return m.closed
	}
	stream := m.streams[streamID]
	if stream == nil {
		return ErrStreamState
	}
	if stream.Stopped() {
		return nil
	}
	highest := stream.HighestReceivedOffset()
	consumed := m.consumedOffsets[streamID]
	stream.StopReading(err)
	if highest > consumed {
		m.consumedOffsets[streamID] = highest
		m.connectionConsumedLocked(highest - consumed)
	}
	return nil
}

func (m *StreamManager) streamConsumed(streamID uint64, stream *RecvStream, n, readOffset uint64) {
	if m == nil || n == 0 {
		return
	}
	m.mu.Lock()
	if current := m.streams[streamID]; current == stream && m.closed == nil {
		m.consumedOffsets[streamID] += n
		m.connectionConsumedLocked(n)
		window := m.streamWindows[streamID]
		maxOffset := stream.MaxOffset()
		if window > 0 && maxOffset >= readOffset && maxOffset-readOffset <= window/2 {
			newLimit := saturatingAddVarint(readOffset, window)
			if newLimit > maxOffset {
				stream.SetMaxOffset(newLimit)
				m.pendingStreamData[streamID] = newLimit
			}
		}
	}
	m.mu.Unlock()
}

func (m *StreamManager) connectionConsumedLocked(n uint64) {
	if n > MaxVarint-m.consumedData {
		m.consumedData = MaxVarint
	} else {
		m.consumedData += n
	}
	if window := m.connectionWindow; window > 0 && m.maxData >= m.consumedData && m.maxData-m.consumedData <= window/2 {
		newLimit := saturatingAddVarint(m.consumedData, window)
		if newLimit > m.maxData {
			m.maxData = newLimit
			m.pendingMaxData = true
		}
	}
}

func saturatingAddVarint(a, b uint64) uint64 {
	if a > MaxVarint-b {
		return MaxVarint
	}
	return a + b
}

// SetMaxData and SetMaxStreams* apply locally advertised increases. QUIC flow
// control limits are monotonic and never decrease during a connection.
func (m *StreamManager) SetMaxData(max uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if max > m.maxData && max <= MaxVarint {
		m.maxData = max
		m.pendingMaxData = true
	}
	m.mu.Unlock()
}

func (m *StreamManager) SetMaxStreamsBidi(max uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if max > m.maxStreamsBidi && max <= 1<<60 {
		m.maxStreamsBidi = max
		m.pendingMaxStreamsBidi = true
	}
	m.mu.Unlock()
}

func (m *StreamManager) SetMaxStreamsUni(max uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if max > m.maxStreamsUni && max <= 1<<60 {
		m.maxStreamsUni = max
		m.pendingMaxStreamsUni = true
	}
	m.mu.Unlock()
}

func (m *StreamManager) ReceivedData() uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.receivedData
}

func (m *StreamManager) BufferedData() int {
	if m == nil {
		return 0
	}
	return m.budget.Buffered()
}

// Stream returns the receive side of an already admitted stream.
func (m *StreamManager) Stream(streamID uint64) (*RecvStream, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	stream, ok := m.streams[streamID]
	m.mu.Unlock()
	return stream, ok
}

// SetStreamMaxData raises the receive limit for one known stream. The caller
// remains responsible for transmitting the corresponding MAX_STREAM_DATA.
func (m *StreamManager) SetStreamMaxData(streamID, maximum uint64) error {
	if m == nil || maximum > MaxVarint {
		return ErrTransportParameter
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return m.closed
	}
	stream := m.streams[streamID]
	if stream == nil {
		return ErrStreamState
	}
	stream.SetMaxOffset(maximum)
	m.pendingStreamData[streamID] = stream.MaxOffset()
	return nil
}

// DrainFlowControlUpdates returns pending MAX_DATA, MAX_STREAM_DATA, and
// MAX_STREAMS frames generated as the application consumes data or retires
// streams. The caller should encode and transmit these frames, then retain no
// references to the returned slice.
func (m *StreamManager) DrainFlowControlUpdates() []Frame {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return nil
	}
	if !m.pendingMaxData && !m.pendingMaxStreamsBidi && !m.pendingMaxStreamsUni && len(m.pendingStreamData) == 0 {
		return nil
	}
	updates := make([]Frame, 0, len(m.pendingStreamData)+3)
	if m.pendingMaxData {
		updates = append(updates, Frame{Type: uint64(FrameMaxData), Maximum: m.maxData})
		m.pendingMaxData = false
	}
	if m.pendingMaxStreamsBidi {
		updates = append(updates, Frame{Type: uint64(FrameMaxStreamsBidi), Maximum: m.maxStreamsBidi})
		m.pendingMaxStreamsBidi = false
	}
	if m.pendingMaxStreamsUni {
		updates = append(updates, Frame{Type: uint64(FrameMaxStreamsUni), Maximum: m.maxStreamsUni})
		m.pendingMaxStreamsUni = false
	}
	streamIDs := make([]uint64, 0, len(m.pendingStreamData))
	for streamID := range m.pendingStreamData {
		streamIDs = append(streamIDs, streamID)
	}
	sort.Slice(streamIDs, func(i, j int) bool { return streamIDs[i] < streamIDs[j] })
	for _, streamID := range streamIDs {
		updates = append(updates, Frame{Type: uint64(FrameMaxStreamData), StreamID: streamID, Maximum: m.pendingStreamData[streamID]})
		delete(m.pendingStreamData, streamID)
	}
	return updates
}

func (m *StreamManager) restoreFlowControlUpdates(updates []Frame) {
	if m == nil || len(updates) == 0 {
		return
	}
	m.mu.Lock()
	if m.closed != nil {
		m.mu.Unlock()
		return
	}
	for _, update := range updates {
		switch update.Type {
		case uint64(FrameMaxData):
			if update.Maximum <= m.maxData {
				m.pendingMaxData = true
			}
		case uint64(FrameMaxStreamsBidi):
			if update.Maximum <= m.maxStreamsBidi {
				m.pendingMaxStreamsBidi = true
			}
		case uint64(FrameMaxStreamsUni):
			if update.Maximum <= m.maxStreamsUni {
				m.pendingMaxStreamsUni = true
			}
		case uint64(FrameMaxStreamData):
			if m.streams[update.StreamID] != nil && update.Maximum <= m.streams[update.StreamID].MaxOffset() {
				m.pendingStreamData[update.StreamID] = maxUint64(m.pendingStreamData[update.StreamID], update.Maximum)
			}
		}
	}
	m.mu.Unlock()
}

// RetireStream releases a completed or stopped receive stream's tracking state
// and replenishes peer MAX_STREAMS credit when enough peer-initiated streams
// have finished.
func (m *StreamManager) RetireStream(streamID uint64) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		return false
	}
	stream, ok := m.streams[streamID]
	if !ok {
		return false
	}
	if !stream.ResetApplied() && !stream.Finished() && !(stream.Stopped() && stream.FinalSizeKnown()) {
		return false
	}
	delete(m.streams, streamID)
	delete(m.streamWindows, streamID)
	delete(m.consumedOffsets, streamID)
	delete(m.pendingStreamData, streamID)

	if streamID&1 != m.localInitiator {
		num := (streamID >> 2) + 1
		if streamID&2 != 0 {
			m.recordRetiredLocked(num, &m.contiguousUni, &m.retiredAboveUni)
			m.retiredUniPending++
			threshold := m.initialStreamsUni / 2
			if threshold < 1 {
				threshold = 1
			}
			if m.retiredUniPending >= threshold && m.maxStreamsUni < 1<<60 {
				add := m.retiredUniPending
				if add > (1<<60)-m.maxStreamsUni {
					add = (1 << 60) - m.maxStreamsUni
				}
				m.maxStreamsUni += add
				m.retiredUniPending = 0
				if add > 0 {
					m.pendingMaxStreamsUni = true
				}
			}
		} else {
			m.recordRetiredLocked(num, &m.contiguousBidi, &m.retiredAboveBidi)
			m.retiredBidiPending++
			threshold := m.initialStreamsBidi / 2
			if threshold < 1 {
				threshold = 1
			}
			if m.retiredBidiPending >= threshold && m.maxStreamsBidi < 1<<60 {
				add := m.retiredBidiPending
				if add > (1<<60)-m.maxStreamsBidi {
					add = (1 << 60) - m.maxStreamsBidi
				}
				m.maxStreamsBidi += add
				m.retiredBidiPending = 0
				if add > 0 {
					m.pendingMaxStreamsBidi = true
				}
			}
		}
	}
	return true
}

func (m *StreamManager) recordRetiredLocked(num uint64, contiguous *uint64, above *[]streamNumberRange) {
	if num <= *contiguous {
		return
	}
	ranges := *above
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].last >= num })
	if i < len(ranges) && ranges[i].first <= num {
		return
	}
	mergeLeft := i > 0 && ranges[i-1].last+1 == num
	mergeRight := i < len(ranges) && num+1 == ranges[i].first
	switch {
	case mergeLeft && mergeRight:
		ranges[i-1].last = ranges[i].last
		copy(ranges[i:], ranges[i+1:])
		ranges = ranges[:len(ranges)-1]
	case mergeLeft:
		ranges[i-1].last = num
	case mergeRight:
		ranges[i].first = num
	default:
		ranges = append(ranges, streamNumberRange{})
		copy(ranges[i+1:], ranges[i:])
		ranges[i] = streamNumberRange{first: num, last: num}
	}
	for len(ranges) > 0 && ranges[0].first <= *contiguous+1 {
		if ranges[0].last > *contiguous {
			*contiguous = ranges[0].last
		}
		copy(ranges, ranges[1:])
		ranges = ranges[:len(ranges)-1]
	}
	*above = ranges
}

func (m *StreamManager) isRetiredLocked(streamID uint64) bool {
	if streamID&1 == m.localInitiator {
		return false
	}
	num := (streamID >> 2) + 1
	if streamID&2 != 0 {
		return num <= m.contiguousUni || streamNumberInRanges(m.retiredAboveUni, num)
	}
	return num <= m.contiguousBidi || streamNumberInRanges(m.retiredAboveBidi, num)
}

func streamNumberInRanges(ranges []streamNumberRange, num uint64) bool {
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].last >= num })
	return i < len(ranges) && ranges[i].first <= num
}

// Close stops admitting receive data and releases all buffered stream bytes.
// Readers blocked on any stream wake with err; a nil error becomes io.EOF.
func (m *StreamManager) Close(err error) {
	if m == nil {
		return
	}
	if err == nil {
		err = io.EOF
	}
	m.mu.Lock()
	if m.closed != nil {
		m.mu.Unlock()
		return
	}
	m.closed = err
	streams := make([]*RecvStream, 0, len(m.streams))
	for _, stream := range m.streams {
		streams = append(streams, stream)
	}
	m.pendingMaxData = false
	clear(m.pendingStreamData)
	m.mu.Unlock()
	for _, stream := range streams {
		stream.Discard(err)
	}
}

func (m *StreamManager) ConsumedData() uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.consumedData
}

// TrackedCount returns the number of currently tracked receive streams.
func (m *StreamManager) TrackedCount() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.streams)
}
