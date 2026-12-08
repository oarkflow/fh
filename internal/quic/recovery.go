package quic

import (
	"errors"
	"sort"
	"time"
)

const (
	PacketThreshold               = uint64(3)
	untrackedPacketHistory        = 64
	persistentCongestionThreshold = 3
	DefaultMaxDatagramSize        = 1200
	DefaultInitialRTT             = 333 * time.Millisecond
	DefaultMaxAckDelay            = 25 * time.Millisecond
	TimerGranularity              = time.Millisecond
)

var (
	ErrAckUnsentPacket          = errors.New("quic: acknowledgment for an unsent packet")
	ErrPacketReference          = errors.New("quic: invalid retransmission frame references")
	ErrUnsentPacketHistoryLimit = errors.New("quic: unsent packet history limit exceeded")
)

const maxUnsentPacketRanges = 4096

type SentPacket struct {
	Number       uint64
	SentAt       time.Time
	Bytes        int
	AckEliciting bool
	InFlight     bool
	Lost         bool
	FrameIDs     []uint64
}

type RecoveryResult struct {
	Acknowledged []*SentPacket
	Lost         []*SentPacket
	RTTSample    time.Duration
}

type RecoveryTimeoutKind uint8

const (
	RecoveryTimeoutNone RecoveryTimeoutKind = iota
	RecoveryTimeoutLoss
	RecoveryTimeoutPTO
)

// recoveryState contains path-wide RTT, congestion, and PTO state. Packet
// number spaces share it while keeping separate sent-packet maps and timers.
type recoveryState struct {
	bytesInFlight    int64
	maxDatagramSize  int64
	minRTT           time.Duration
	latestRTT        time.Duration
	smoothedRTT      time.Duration
	rttVariance      time.Duration
	hasRTTSample     bool
	maxAckDelay      time.Duration
	ackDelayExponent uint8
	cwnd             int64
	ssthresh         int64
	recoveryStart    time.Time
	ptoCount         uint32
	avoidanceCredit  int64
	nextPacedSend    time.Time
	packetHistory    []*congestionPacketHistory
	historyByPacket  map[*SentPacket]*congestionPacketHistory
}

type congestionPacketHistory struct {
	sentAt         time.Time
	status         uint8
	afterRTTSample bool
}

const (
	congestionPacketPending uint8 = iota
	congestionPacketAcked
	congestionPacketLost
	congestionPacketDiscarded
)

// Recovery tracks sent packets, RTT, loss thresholds, probe timeout, and
// congestion state for one QUIC packet-number space.
type Recovery struct {
	sent             map[uint64]*SentPacket
	order            []uint64
	unsentRanges     []AckRange
	untrackedSent    [untrackedPacketHistory]untrackedSentPacket
	state            *recoveryState
	largestSent      uint64
	hasSent          bool
	largestAcked     uint64
	hasAcked         bool
	lastAckEliciting time.Time
	hasAckEliciting  bool
	hasECN           bool
	ecnDisabled      bool
	lastECN          [3]uint64
}

type untrackedSentPacket struct {
	number uint64
	sentAt time.Time
	valid  bool
	acked  bool
}

func NewRecovery(maxDatagramSize int) *Recovery {
	if maxDatagramSize < DefaultMaxDatagramSize {
		maxDatagramSize = DefaultMaxDatagramSize
	}
	m := int64(maxDatagramSize)
	return &Recovery{
		sent: make(map[uint64]*SentPacket),
		state: &recoveryState{
			maxDatagramSize: m, cwnd: 10 * m, ssthresh: int64(^uint64(0) >> 1),
			maxAckDelay: DefaultMaxAckDelay, smoothedRTT: DefaultInitialRTT,
			rttVariance: DefaultInitialRTT / 2, historyByPacket: make(map[*SentPacket]*congestionPacketHistory),
		},
	}
}

// ShareState makes another packet-number space use this recovery path's
// connection-wide RTT, congestion window, and PTO backoff state.
func (r *Recovery) ShareState(other *Recovery) error {
	if r == nil || other == nil || r.state == nil || other.state == nil {
		return ErrMalformedPacket
	}
	r.state = other.state
	return nil
}

func (r *Recovery) SetPeerAckParameters(exponent uint8, maxDelay time.Duration) error {
	if r == nil || exponent > 20 || maxDelay < 0 || maxDelay >= 1<<14*time.Millisecond {
		return ErrTransportParameter
	}
	r.state.ackDelayExponent = exponent
	r.state.maxAckDelay = maxDelay
	return nil
}

func (r *Recovery) OnPacketSent(p SentPacket) error {
	if r == nil || p.Number > MaxVarint || p.Bytes < 0 || p.Number <= r.largestSent && r.hasSent {
		return ErrMalformedPacket
	}
	if len(p.FrameIDs) > 4096 || len(p.FrameIDs) != 0 && !p.AckEliciting {
		return ErrPacketReference
	}
	var unsent AckRange
	hasUnsent := false
	if !r.hasSent && p.Number > 0 {
		unsent = AckRange{Smallest: 0, Largest: p.Number - 1}
		hasUnsent = true
	} else if r.hasSent && p.Number > r.largestSent+1 {
		unsent = AckRange{Smallest: r.largestSent + 1, Largest: p.Number - 1}
		hasUnsent = true
	}
	p.InFlight = p.InFlight || p.AckEliciting
	if p.InFlight && p.Bytes == 0 {
		return ErrMalformedPacket
	}
	if hasUnsent && len(r.unsentRanges) >= maxUnsentPacketRanges {
		// Stop recovery rather than forget a gap and accept an ACK for a packet
		// that was never sent. This can only be reached after repeated local
		// packet-number consumption without transmission.
		return ErrUnsentPacketHistoryLimit
	}
	r.largestSent, r.hasSent = p.Number, true
	if hasUnsent {
		r.unsentRanges = append(r.unsentRanges, unsent)
	}
	if !p.AckEliciting && !p.InFlight {
		// ACK-only packets are not in flight, but retaining a bounded history
		// lets RTT sampling use the largest newly acknowledged packet when it
		// is itself non-ack-eliciting.
		r.untrackedSent[p.Number%untrackedPacketHistory] = untrackedSentPacket{
			number: p.Number, sentAt: p.SentAt, valid: true,
		}
		return nil
	}
	if p.InFlight {
		r.state.bytesInFlight += int64(p.Bytes)
		if p.AckEliciting {
			r.lastAckEliciting = p.SentAt
			r.hasAckEliciting = true
		}
	}
	p.Lost = false
	cp := p
	cp.FrameIDs = append([]uint64(nil), p.FrameIDs...)
	sent := &cp
	r.sent[p.Number] = sent
	r.order = append(r.order, p.Number)
	if sent.AckEliciting && sent.InFlight {
		history := &congestionPacketHistory{sentAt: sent.SentAt, afterRTTSample: r.state.hasRTTSample}
		r.state.packetHistory = append(r.state.packetHistory, history)
		r.state.historyByPacket[sent] = history
	}
	return nil
}

func (r *Recovery) OnAck(frame Frame, receivedAt time.Time, appDataSpace bool) (RecoveryResult, error) {
	var result RecoveryResult
	if r == nil || frame.Type != uint64(FrameAck) && frame.Type != uint64(FrameAckECN) || len(frame.Ranges) == 0 {
		return result, ErrMalformedFrame
	}
	if !r.hasSent || frame.Ranges[0].Largest > r.largestSent {
		return result, ErrAckUnsentPacket
	}
	for i, ackRange := range frame.Ranges {
		if ackRange.Smallest > ackRange.Largest || ackRange.Largest > MaxVarint {
			return result, ErrMalformedFrame
		}
		if i > 0 && frame.Ranges[i-1].Smallest <= ackRange.Largest+1 {
			return result, ErrMalformedFrame
		}
		if acknowledgesUnsent(ackRange, r.unsentRanges) {
			return result, ErrAckUnsentPacket
		}
	}
	var largestNewlyAcknowledgedNumber uint64
	var largestNewlyAcknowledgedSentAt time.Time
	hasLargestNewlyAcknowledged := false
	hasAckElicitingAcknowledgment := false
	for _, number := range r.order {
		packet, ok := r.sent[number]
		if !ok || !numberInAckRanges(number, frame.Ranges) {
			continue
		}
		delete(r.sent, number)
		if history := r.state.historyByPacket[packet]; history != nil {
			history.status = congestionPacketAcked
			delete(r.state.historyByPacket, packet)
		}
		if !hasLargestNewlyAcknowledged || packet.Number > largestNewlyAcknowledgedNumber {
			largestNewlyAcknowledgedNumber = packet.Number
			largestNewlyAcknowledgedSentAt = packet.SentAt
			hasLargestNewlyAcknowledged = true
		}
		hasAckElicitingAcknowledgment = hasAckElicitingAcknowledgment || packet.AckEliciting
		if packet.InFlight {
			r.state.bytesInFlight -= int64(packet.Bytes)
		}
		result.Acknowledged = append(result.Acknowledged, packet)
	}
	for i := range r.untrackedSent {
		packet := &r.untrackedSent[i]
		if !packet.valid || packet.acked || !numberInAckRanges(packet.number, frame.Ranges) {
			continue
		}
		packet.acked = true
		if !hasLargestNewlyAcknowledged || packet.number > largestNewlyAcknowledgedNumber {
			largestNewlyAcknowledgedNumber = packet.number
			largestNewlyAcknowledgedSentAt = packet.sentAt
			hasLargestNewlyAcknowledged = true
		}
	}
	if hasLargestNewlyAcknowledged && largestNewlyAcknowledgedNumber == frame.Ranges[0].Largest && hasAckElicitingAcknowledgment {
		sample := receivedAt.Sub(largestNewlyAcknowledgedSentAt)
		if sample >= 0 {
			result.RTTSample = sample
			maxMicros := uint64((time.Duration(1<<63-1) / time.Microsecond) >> r.state.ackDelayExponent)
			ackDelay := r.state.maxAckDelay
			if frame.ACKDelay <= maxMicros {
				ackDelay = time.Duration(frame.ACKDelay<<r.state.ackDelayExponent) * time.Microsecond
			}
			if !appDataSpace || ackDelay > r.state.maxAckDelay {
				ackDelay = r.state.maxAckDelay
			}
			r.updateRTT(sample, ackDelay, appDataSpace)
		}
	}
	if r.state.bytesInFlight < 0 {
		r.state.bytesInFlight = 0
	}
	if frame.Ranges[0].Largest > r.largestAcked || !r.hasAcked {
		r.largestAcked, r.hasAcked = frame.Ranges[0].Largest, true
	}
	if len(result.Acknowledged) > 0 {
		r.state.ptoCount = 0
	}
	if frame.Type == uint64(FrameAckECN) && !r.ecnDisabled {
		if r.hasECN && (frame.ECN[0] < r.lastECN[0] || frame.ECN[1] < r.lastECN[1] || frame.ECN[2] < r.lastECN[2]) {
			// RFC 9000 §13.4.2.1: ECN counts must not decrease; disable ECN
			// processing for this space if a peer violates monotonicity.
			r.ecnDisabled = true
		} else {
			r.lastECN = frame.ECN
			r.hasECN = true
		}
	}
	result.Lost = r.detectLost(receivedAt)
	// Process losses before ACK-driven window growth. A loss in this ACK may
	// start a recovery period, in which ACKs for packets sent before that
	// period must not increase the congestion window.
	for _, packet := range result.Acknowledged {
		r.onCongestionAck(packet)
	}
	r.compactSentOrder()
	return result, nil
}

func acknowledgesUnsent(ack AckRange, unsent []AckRange) bool {
	// unsent ranges are appended in packet-number order by OnPacketSent.
	lo, hi := 0, len(unsent)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if unsent[mid].Largest < ack.Smallest {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(unsent) && unsent[lo].Smallest <= ack.Largest
}

func (r *Recovery) detectLost(now time.Time) []*SentPacket {
	if r == nil || !r.hasAcked {
		return nil
	}
	threshold := r.lossDelay()
	lost := make([]*SentPacket, 0, 2)
	for _, number := range r.order {
		packet, ok := r.sent[number]
		if !ok || !packet.InFlight {
			continue
		}
		packetThresholdLost := number <= r.largestAcked && r.largestAcked-number >= PacketThreshold
		timeThresholdLost := number < r.largestAcked && now.Sub(packet.SentAt) >= threshold
		if !packetThresholdLost && !timeThresholdLost {
			continue
		}
		delete(r.sent, number)
		packet.Lost = true
		if history := r.state.historyByPacket[packet]; history != nil {
			history.status = congestionPacketLost
			delete(r.state.historyByPacket, packet)
		}
		if packet.InFlight {
			r.state.bytesInFlight -= int64(packet.Bytes)
		}
		lost = append(lost, packet)
		r.onCongestionLoss(packet, now)
	}
	if r.state.bytesInFlight < 0 {
		r.state.bytesInFlight = 0
	}
	r.detectPersistentCongestion(now)
	return lost
}

func (r *Recovery) lossDelay() time.Duration {
	base := r.state.latestRTT
	if r.state.smoothedRTT > base {
		base = r.state.smoothedRTT
	}
	if base == 0 {
		base = DefaultInitialRTT
	}
	delay := base * 9 / 8
	if delay < TimerGranularity {
		return TimerGranularity
	}
	return delay
}

func (r *Recovery) updateRTT(sample, ackDelay time.Duration, appDataSpace bool) {
	r.state.latestRTT = sample
	if r.state.minRTT == 0 || sample < r.state.minRTT {
		r.state.minRTT = sample
	}
	adjusted := sample
	if appDataSpace && sample-r.state.minRTT > ackDelay {
		adjusted = sample - ackDelay
	}
	if !r.state.hasRTTSample {
		r.state.smoothedRTT = adjusted
		r.state.rttVariance = adjusted / 2
		r.state.hasRTTSample = true
		return
	}
	diff := r.state.smoothedRTT - adjusted
	if diff < 0 {
		diff = -diff
	}
	r.state.rttVariance = (3*r.state.rttVariance + diff) / 4
	r.state.smoothedRTT = (7*r.state.smoothedRTT + adjusted) / 8
}

func (r *Recovery) PTO(appDataSpace bool) time.Duration {
	if r == nil {
		return time.Second
	}
	srtt := r.state.smoothedRTT
	if srtt == 0 {
		srtt = DefaultInitialRTT
	}
	variance := 4 * r.state.rttVariance
	if variance < TimerGranularity {
		variance = TimerGranularity
	}
	pto := srtt + variance
	if appDataSpace {
		pto += r.state.maxAckDelay
	}
	shift := r.state.ptoCount
	if shift > 16 {
		shift = 16
	}
	if pto > (time.Duration(1<<63-1) >> shift) {
		return time.Duration(1<<63 - 1)
	}
	return pto << shift
}

func (r *Recovery) OnPTO() {
	if r != nil && r.state != nil && r.state.ptoCount < ^uint32(0) {
		r.state.ptoCount++
	}
}

func (r *Recovery) ResetPTO() {
	if r != nil && r.state != nil {
		r.state.ptoCount = 0
	}
}

// DiscardPackets removes sent-packet state for a space without rewinding its
// packet-number sequence. It is used when QUIC Retry invalidates Initial keys.
func (r *Recovery) DiscardPackets() {
	if r == nil || r.state == nil {
		return
	}
	for _, packet := range r.sent {
		if packet != nil && packet.InFlight {
			r.state.bytesInFlight -= int64(packet.Bytes)
			if r.state.bytesInFlight < 0 {
				r.state.bytesInFlight = 0
			}
		}
		if packet != nil {
			if history := r.state.historyByPacket[packet]; history != nil {
				history.status = congestionPacketDiscarded
				delete(r.state.historyByPacket, packet)
			}
		}
	}
	clear(r.sent)
	r.order = r.order[:0]
	r.hasAcked = false
	r.largestAcked = 0
	r.hasAckEliciting = false
	r.lastAckEliciting = time.Time{}
	clear(r.untrackedSent[:])
	r.state.ptoCount = 0
}

// NextTimeout returns the next loss-detection deadline for this packet-number
// space. Time-threshold loss takes precedence over PTO when both are armed.
func (r *Recovery) NextTimeout(appDataSpace bool) (time.Time, RecoveryTimeoutKind, bool) {
	if r == nil || !r.hasAckEliciting {
		return time.Time{}, RecoveryTimeoutNone, false
	}
	var lossDeadline time.Time
	hasOutstanding := false
	for _, number := range r.order {
		packet := r.sent[number]
		if packet == nil || !packet.AckEliciting {
			continue
		}
		hasOutstanding = true
		if !r.hasAcked || number >= r.largestAcked {
			continue
		}
		deadline := packet.SentAt.Add(r.lossDelay())
		if lossDeadline.IsZero() || deadline.Before(lossDeadline) {
			lossDeadline = deadline
		}
	}
	if !hasOutstanding {
		return time.Time{}, RecoveryTimeoutNone, false
	}
	if !lossDeadline.IsZero() {
		return lossDeadline, RecoveryTimeoutLoss, true
	}
	return r.lastAckEliciting.Add(r.PTO(appDataSpace)), RecoveryTimeoutPTO, true
}

// OnTimeout applies a due time-threshold loss event or advances PTO backoff.
// PTO does not declare packets lost; the caller must send an ack-eliciting
// probe in the returned packet-number space.
func (r *Recovery) OnTimeout(now time.Time, appDataSpace bool) (RecoveryResult, RecoveryTimeoutKind, bool) {
	var result RecoveryResult
	deadline, kind, ok := r.NextTimeout(appDataSpace)
	if !ok || deadline.After(now) {
		return result, RecoveryTimeoutNone, false
	}
	switch kind {
	case RecoveryTimeoutLoss:
		result.Lost = r.detectLost(now)
		r.compactSentOrder()
		if len(result.Lost) == 0 {
			return result, RecoveryTimeoutNone, false
		}
	case RecoveryTimeoutPTO:
		r.OnPTO()
	default:
		return result, RecoveryTimeoutNone, false
	}
	return result, kind, true
}

func (r *Recovery) BytesInFlight() int64 {
	if r == nil {
		return 0
	}
	return r.state.bytesInFlight
}

// CanSend reports whether an ack-eliciting packet of bytes can enter the
// congestion window without exceeding the current bytes-in-flight limit.
func (r *Recovery) CanSend(bytes int) bool {
	if r == nil || bytes < 0 {
		return false
	}
	return int64(bytes) <= r.state.cwnd-r.state.bytesInFlight
}

// PacingDelay returns how long the sender should wait before transmitting a
// packet of size bytes under cwnd/RTT pacing (RFC 9002 §7.7).
func (r *Recovery) PacingDelay(bytes int, now time.Time) time.Duration {
	if r == nil || bytes <= 0 || r.state.cwnd <= 0 {
		return 0
	}
	if !r.state.nextPacedSend.IsZero() && now.Before(r.state.nextPacedSend) {
		return r.state.nextPacedSend.Sub(now)
	}
	return 0
}

// OnPacedSend advances the pacing schedule after transmitting bytes.
func (r *Recovery) OnPacedSend(bytes int, now time.Time) {
	if r == nil || bytes <= 0 || r.state.cwnd <= 0 {
		return
	}
	rtt := r.state.smoothedRTT
	if rtt <= 0 {
		rtt = DefaultInitialRTT
	}
	interval := time.Duration(float64(rtt) * float64(bytes) / (1.25 * float64(r.state.cwnd)))
	if interval > 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	base := now
	if !r.state.nextPacedSend.IsZero() && r.state.nextPacedSend.After(base) {
		base = r.state.nextPacedSend
	}
	r.state.nextPacedSend = base.Add(interval)
}

// LargestAcked returns the largest peer-acknowledged packet number.
func (r *Recovery) LargestAcked() (uint64, bool) {
	if r == nil {
		return 0, false
	}
	return r.largestAcked, r.hasAcked
}

func (r *Recovery) CongestionWindow() int64 {
	if r == nil {
		return 0
	}
	return r.state.cwnd
}
func (r *Recovery) SmoothedRTT() time.Duration {
	if r == nil {
		return 0
	}
	return r.state.smoothedRTT
}

func (r *Recovery) onCongestionAck(packet *SentPacket) {
	if packet == nil || !packet.InFlight || !r.state.recoveryStart.IsZero() && !packet.SentAt.After(r.state.recoveryStart) {
		return
	}
	bytes := packet.Bytes
	if r.state.cwnd < r.state.ssthresh {
		r.state.cwnd += int64(bytes)
		return
	}
	r.state.avoidanceCredit += int64(bytes) * r.state.maxDatagramSize
	if r.state.avoidanceCredit >= r.state.cwnd {
		increment := r.state.avoidanceCredit / r.state.cwnd
		r.state.cwnd += increment
		r.state.avoidanceCredit %= r.state.cwnd
	}
}

func (r *Recovery) onCongestionLoss(packet *SentPacket, now time.Time) {
	if packet == nil || !packet.InFlight || !r.state.recoveryStart.IsZero() && !packet.SentAt.After(r.state.recoveryStart) {
		return
	}
	r.state.recoveryStart = now
	r.state.ssthresh = r.state.cwnd / 2
	minimum := 2 * r.state.maxDatagramSize
	if r.state.ssthresh < minimum {
		r.state.ssthresh = minimum
	}
	r.state.cwnd = r.state.ssthresh
	r.state.avoidanceCredit = 0
}

// detectPersistentCongestion checks the path-wide send history, shared by all
// packet-number spaces. A pending packet, acknowledged packet, or discarded
// space breaks a run. Only packets sent after an RTT sample may contribute.
func (r *Recovery) detectPersistentCongestion(now time.Time) {
	if r == nil || r.state == nil || len(r.state.packetHistory) == 0 || !r.state.hasRTTSample {
		return
	}
	duration := persistentCongestionDuration(r.state.smoothedRTT, r.state.rttVariance, r.state.maxAckDelay)
	if duration <= 0 {
		return
	}
	history := r.state.packetHistory
	start := -1
	eligibleLost := 0
	pruneThrough := -1
	persistent := false
	for i, packet := range history {
		if packet.afterRTTSample && packet.status == congestionPacketLost {
			if start < 0 {
				start = i
				eligibleLost = 0
			}
			eligibleLost++
			if eligibleLost >= 2 && packet.sentAt.Sub(history[start].sentAt) >= duration {
				persistent = true
				pruneThrough = i
				break
			}
			continue
		}
		if packet.status == congestionPacketAcked || packet.status == congestionPacketDiscarded {
			// No packet before this barrier can belong to a future uninterrupted
			// loss run, so release that prefix even if the following run is open.
			pruneThrough = i
		}
		start = -1
		eligibleLost = 0
	}
	if persistent {
		minimum := 2 * r.state.maxDatagramSize
		r.state.cwnd = minimum
		r.state.ssthresh = minimum
		r.state.avoidanceCredit = 0
		r.state.recoveryStart = now
	}
	if pruneThrough >= 0 {
		remaining := len(history) - pruneThrough - 1
		copy(history, history[pruneThrough+1:])
		r.state.packetHistory = history[:remaining]
	}
}

func persistentCongestionDuration(smoothedRTT, rttVariance, maxAckDelay time.Duration) time.Duration {
	if smoothedRTT < 0 || rttVariance < 0 || maxAckDelay < 0 {
		return 0
	}
	variance := rttVariance
	if variance > time.Duration(1<<63-1)/4 {
		variance = time.Duration(1<<63 - 1)
	} else {
		variance *= 4
	}
	if variance < TimerGranularity {
		variance = TimerGranularity
	}
	maximum := time.Duration(1<<63 - 1)
	total := smoothedRTT
	if maximum-total < variance {
		return maximum
	}
	total += variance
	if maximum-total < maxAckDelay {
		return maximum
	}
	total += maxAckDelay
	if total > maximum/persistentCongestionThreshold {
		return maximum
	}
	return total * persistentCongestionThreshold
}

func numberInAckRanges(number uint64, ranges []AckRange) bool {
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].Smallest <= number })
	return i < len(ranges) && number <= ranges[i].Largest
}

func (r *Recovery) compactSentOrder() {
	if len(r.order) < 256 {
		return
	}
	n := 0
	for _, number := range r.order {
		if _, ok := r.sent[number]; ok {
			r.order[n] = number
			n++
		}
	}
	r.order = r.order[:n]
}
