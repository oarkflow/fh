package quic

import (
	"errors"
	"sort"
	"sync"
)

const (
	DefaultReliableQueueBytes  = 4 << 20
	DefaultReliableQueueFrames = 4096
)

var (
	ErrReliableQueueFull     = errors.New("quic: reliable frame queue limit exceeded")
	ErrReliableFrameTooLarge = errors.New("quic: retransmittable frame exceeds packet budget")
	ErrReliableFrameState    = errors.New("quic: invalid retransmittable frame state")
)

type reliableFrame struct {
	wire     []byte
	queued   bool
	inFlight int
}

// OutboundFrame is an immutable encoded QUIC frame selected for packetization.
// Treat Wire as read-only and retain ID until the packet send is committed.
type OutboundFrame struct {
	ID   uint64
	Wire []byte
}

// ReliableFrameQueue tracks logical retransmittable frames across packet
// loss and acknowledgment. It stores each frame once, even when the same frame
// is sent in multiple packets, and bounds retained bytes and frame count.
// Its queue operations are safe to call from concurrent stream writers and a
// serialized packet scheduler; Recovery itself remains event-loop confined.
type ReliableFrameQueue struct {
	mu        sync.Mutex
	changed   chan struct{}
	maxBytes  int
	maxFrames int
	bytes     int
	nextID    uint64
	frames    map[uint64]*reliableFrame
	pending   []uint64
	pendingAt int
	packets   map[uint64][]uint64
}

func NewReliableFrameQueue(maxBytes, maxFrames int) *ReliableFrameQueue {
	if maxBytes <= 0 {
		maxBytes = DefaultReliableQueueBytes
	}
	if maxFrames <= 0 {
		maxFrames = DefaultReliableQueueFrames
	}
	return &ReliableFrameQueue{
		changed: make(chan struct{}), maxBytes: maxBytes, maxFrames: maxFrames, nextID: 1,
		frames:  make(map[uint64]*reliableFrame),
		packets: make(map[uint64][]uint64),
	}
}

// Enqueue copies one encoded logical frame into bounded retransmission
// storage. Retransmission must use a fresh packet number and packet protection.
func (q *ReliableFrameQueue) Enqueue(wire []byte) (uint64, error) {
	if q == nil || len(wire) == 0 {
		return 0, ErrReliableFrameState
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.enqueueLocked(wire, false)
}

// enqueueOwned transfers a freshly allocated immutable frame to the queue.
// Callers must not retain or mutate wire after this succeeds.
func (q *ReliableFrameQueue) enqueueOwned(wire []byte) (uint64, error) {
	if q == nil || len(wire) == 0 {
		return 0, ErrReliableFrameState
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.enqueueLocked(wire, true)
}

// EnqueueBatch commits a group of logical frames atomically. It is used for
// flow-control updates so queue pressure cannot lose already-issued credit.
func (q *ReliableFrameQueue) EnqueueBatch(wires [][]byte) ([]uint64, error) {
	if q == nil || len(wires) == 0 {
		return nil, ErrReliableFrameState
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(wires) > q.maxFrames-len(q.frames) || q.nextID == 0 || q.nextID > MaxVarint || uint64(len(wires)-1) > MaxVarint-q.nextID {
		return nil, ErrReliableQueueFull
	}
	total := 0
	for _, wire := range wires {
		if len(wire) == 0 || len(wire) > q.maxBytes-total-q.bytes {
			return nil, ErrReliableQueueFull
		}
		total += len(wire)
	}
	ids := make([]uint64, len(wires))
	for i, wire := range wires {
		id, err := q.enqueueLocked(wire, false)
		if err != nil {
			return nil, err // Capacity and IDs were validated above.
		}
		ids[i] = id
	}
	return ids, nil
}

func (q *ReliableFrameQueue) enqueueLocked(wire []byte, owned bool) (uint64, error) {
	if q.nextID == 0 || q.nextID > MaxVarint || len(q.frames) >= q.maxFrames || len(wire) > q.maxBytes-q.bytes {
		return 0, ErrReliableQueueFull
	}
	id := q.nextID
	q.nextID++
	stored := wire
	if !owned {
		stored = append([]byte(nil), wire...)
	}
	q.frames[id] = &reliableFrame{wire: stored, queued: true}
	q.pending = append(q.pending, id)
	q.bytes += len(wire)
	return id, nil
}

// Pending returns queued frames whose combined wire bytes fit maxBytes. The
// returned frame bytes alias queue-owned immutable storage until acknowledged.
func (q *ReliableFrameQueue) Pending(maxBytes int) ([]OutboundFrame, int, error) {
	frames, total, err := q.PendingInto(nil, maxBytes)
	if err != nil {
		return nil, 0, err
	}
	return frames, total, nil
}

// PendingInto fills caller-owned storage with queued frames whose combined
// wire bytes fit maxBytes. The returned frame bytes alias queue-owned immutable
// storage until acknowledged; dst must not be shared concurrently.
func (q *ReliableFrameQueue) PendingInto(dst []OutboundFrame, maxBytes int) ([]OutboundFrame, int, error) {
	if q == nil {
		return nil, 0, ErrReliableFrameState
	}
	frames := dst[:0]
	q.mu.Lock()
	defer q.mu.Unlock()
	if maxBytes <= 0 {
		return frames, 0, ErrReliableFrameTooLarge
	}
	total := 0
	for i := q.pendingAt; i < len(q.pending); i++ {
		id := q.pending[i]
		frame := q.frames[id]
		if frame == nil || !frame.queued {
			continue
		}
		if len(frame.wire) > maxBytes-total {
			if total == 0 {
				return frames, 0, ErrReliableFrameTooLarge
			}
			break
		}
		frames = append(frames, OutboundFrame{ID: id, Wire: frame.wire})
		total += len(frame.wire)
	}
	return frames, total, nil
}

// PacketSent atomically records the packet in Recovery and associates the
// selected pending frames with it. On error, frame queue state is unchanged.
func (q *ReliableFrameQueue) PacketSent(recovery *Recovery, packet SentPacket, frameIDs []uint64) error {
	if q == nil || recovery == nil || !packet.AckEliciting || len(frameIDs) == 0 || len(frameIDs) > 4096 {
		return ErrReliableFrameState
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.packets[packet.Number]; exists {
		return ErrReliableFrameState
	}
	seen := make(map[uint64]struct{}, len(frameIDs))
	for _, id := range frameIDs {
		frame := q.frames[id]
		if frame == nil || !frame.queued {
			return ErrReliableFrameState
		}
		if _, duplicate := seen[id]; duplicate {
			return ErrReliableFrameState
		}
		seen[id] = struct{}{}
	}
	packet.FrameIDs = append([]uint64(nil), frameIDs...)
	if err := recovery.OnPacketSent(packet); err != nil {
		return err
	}
	ids := append([]uint64(nil), frameIDs...)
	q.packets[packet.Number] = ids
	for _, id := range ids {
		frame := q.frames[id]
		frame.queued = false
		frame.inFlight++
	}
	q.compactPending()
	return nil
}

// ApplyRecovery releases acknowledged frames and requeues lost frames only
// when no other outstanding packet still carries the same logical frame.
func (q *ReliableFrameQueue) ApplyRecovery(result RecoveryResult) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	oldBytes := q.bytes
	for _, packet := range result.Acknowledged {
		if packet != nil {
			q.packetAcknowledged(packet.Number)
		}
	}
	for _, packet := range result.Lost {
		if packet != nil {
			q.packetLost(packet.Number)
		}
	}
	if q.bytes < oldBytes {
		close(q.changed)
		q.changed = make(chan struct{})
	}
}

func (q *ReliableFrameQueue) changedChannel() <-chan struct{} {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	changed := q.changed
	q.mu.Unlock()
	return changed
}

func (q *ReliableFrameQueue) packetAcknowledged(packetNumber uint64) {
	ids, ok := q.packets[packetNumber]
	if !ok {
		return
	}
	delete(q.packets, packetNumber)
	for _, id := range ids {
		frame := q.frames[id]
		if frame == nil {
			continue
		}
		q.bytes -= len(frame.wire)
		delete(q.frames, id)
	}
	q.compactPending()
}

func (q *ReliableFrameQueue) packetLost(packetNumber uint64) {
	ids, ok := q.packets[packetNumber]
	if !ok {
		return
	}
	delete(q.packets, packetNumber)
	for _, id := range ids {
		frame := q.frames[id]
		if frame == nil {
			continue
		}
		if frame.inFlight > 0 {
			frame.inFlight--
		}
		if frame.inFlight == 0 && !frame.queued {
			frame.queued = true
			q.pending = append(q.pending, id)
		}
	}
	q.compactPending()
}

func (q *ReliableFrameQueue) PendingFrames() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for i := q.pendingAt; i < len(q.pending); i++ {
		if frame := q.frames[q.pending[i]]; frame != nil && frame.queued {
			n++
		}
	}
	return n
}

// RequeueProbe makes one ack-eliciting logical frame available for a PTO
// probe without declaring any outstanding transmission lost. It returns
// false when the queue has no frame that can serve as a probe.
func (q *ReliableFrameQueue) RequeueProbe() bool {
	return q.RequeueProbeBatch(1)
}

// RequeueProbeBatch makes up to maxBytes of in-flight ack-eliciting frames
// available for a PTO probe without declaring any transmission lost. At least
// one frame is requeued if any in-flight frame exists.
func (q *ReliableFrameQueue) RequeueProbeBatch(maxBytes int) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := q.pendingAt; i < len(q.pending); i++ {
		frame := q.frames[q.pending[i]]
		if frame != nil && frame.queued {
			return true
		}
	}
	var ids []uint64
	for id, frame := range q.frames {
		if frame.inFlight > 0 && !frame.queued {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return false
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	total := 0
	added := false
	for _, id := range ids {
		frame := q.frames[id]
		if added && maxBytes > 0 && total+len(frame.wire) > maxBytes {
			break
		}
		frame.queued = true
		q.pending = append(q.pending, id)
		total += len(frame.wire)
		added = true
		if maxBytes <= 1 {
			break
		}
	}
	return added
}

func (q *ReliableFrameQueue) RetainedBytes() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Reset discards all queued and in-flight frame state (e.g., when an
// encryption level is retired).
func (q *ReliableFrameQueue) Reset() {
	if q == nil {
		return
	}
	q.mu.Lock()
	clear(q.frames)
	clear(q.packets)
	q.pending = q.pending[:0]
	q.pendingAt = 0
	q.bytes = 0
	q.mu.Unlock()
}

// RequeueAll marks every retained logical frame pending and forgets its prior
// packet associations. QUIC Retry uses this to resend Initial CRYPTO data
// under keys derived from the Retry source connection ID.
func (q *ReliableFrameQueue) RequeueAll() {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.pending = q.pending[:0]
	q.pendingAt = 0
	clear(q.packets)
	ids := make([]uint64, 0, len(q.frames))
	for id, frame := range q.frames {
		frame.queued = true
		frame.inFlight = 0
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	q.pending = append(q.pending, ids...)
	close(q.changed)
	q.changed = make(chan struct{})
	q.mu.Unlock()
}

func (q *ReliableFrameQueue) compactPending() {
	for q.pendingAt < len(q.pending) {
		id := q.pending[q.pendingAt]
		frame := q.frames[id]
		if frame != nil && frame.queued {
			break
		}
		q.pendingAt++
	}
	if q.pendingAt == len(q.pending) {
		q.pending = q.pending[:0]
		q.pendingAt = 0
	} else if q.pendingAt >= 256 && q.pendingAt*2 >= len(q.pending) {
		copy(q.pending, q.pending[q.pendingAt:])
		q.pending = q.pending[:len(q.pending)-q.pendingAt]
		q.pendingAt = 0
	}
}
