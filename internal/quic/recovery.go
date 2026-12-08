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

const (
	maxUnsentPacketRanges = 4096
	maxECNSentRanges      = 4096
)

type SentPacket struct {
	Number       uint64
	SentAt       time.Time
	Bytes        int
	ECNCodepoint uint8
	AckEliciting bool
	InFlight     bool
	MTUProbe     bool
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

// ECNState represents the RFC 9000 §13.4.1 ECN validation lifecycle on a path.
type ECNState uint8

const (
	ECNTesting ECNState = iota
	ECNCapable
	ECNFailed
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
	mtuProbe       bool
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
	sent                  map[uint64]*SentPacket
	order                 []uint64
	unsentRanges          []AckRange
	untrackedSent         [untrackedPacketHistory]untrackedSentPacket
	state                 *recoveryState
	largestSent           uint64
	hasSent               bool
	largestAcked          uint64
	hasAcked              bool
	largestAckedSentAt    time.Time
	hasLargestAckedSentAt bool
	lastAckEliciting      time.Time
	hasAckEliciting       bool
	hasECN                bool
	ecnDisabled           bool
	ecnState              ECNState
	ecnTestingSent        uint64
	ecnTestingLost        uint64
	lastECN               [3]uint64
	ecnSent               [3]uint64
	ecnAckedPending       [2]uint64
	ecnPending            []ecnSentRange
	ecnScratch            []ecnSentRange
}

type untrackedSentPacket struct {
	number uint64
	sentAt time.Time
	valid  bool
	acked  bool
}

// ecnSentRange records consecutive packets sent with the same ECT marking.
// Keeping ranges lets recovery validate late ACKs without retaining a map
// entry for every sent packet.
type ecnSentRange struct {
	smallest  uint64
	largest   uint64
	codepoint uint8
}

func NewRecovery(maxDatagramSize int) *Recovery {
	if maxDatagramSize < DefaultMaxDatagramSize {
		maxDatagramSize = DefaultMaxDatagramSize
	}
	if maxDatagramSize > MaxUDPPayloadSize {
		maxDatagramSize = MaxUDPPayloadSize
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

// ResetPath resets RTT, congestion window, and PTO state upon migrating to a
// new network path (RFC 9000 §9.4 / RFC 9002 §6.2.4).
func (r *Recovery) ResetPath() {
	if r == nil || r.state == nil {
		return
	}
	m := r.state.maxDatagramSize
	r.state.minRTT = 0
	r.state.latestRTT = 0
	r.state.smoothedRTT = DefaultInitialRTT
	r.state.rttVariance = DefaultInitialRTT / 2
	r.state.hasRTTSample = false
	r.state.cwnd = 10 * m
	r.state.ssthresh = int64(^uint64(0) >> 1)
	r.state.recoveryStart = time.Time{}
	r.state.ptoCount = 0
	r.state.avoidanceCredit = 0
	r.state.nextPacedSend = time.Time{}
	r.ecnState = ECNTesting
	r.ecnDisabled = false
	r.ecnTestingSent = 0
	r.ecnTestingLost = 0
	r.ecnAckedPending = [2]uint64{}
	// ACK_ECN counters and sent-mark totals are cumulative for the packet
	// number space. Keep those baselines across migration, but forget old-path
	// marks so only acknowledgments for the new path can complete validation.
	r.ecnPending = nil
	r.ecnScratch = r.ecnScratch[:0]
}

func (r *Recovery) OnPacketSent(p SentPacket) error {
	if r == nil || p.Number > MaxVarint || p.Bytes < 0 || p.Bytes > MaxUDPPayloadSize || p.ECNCodepoint > 3 || p.Number <= r.largestSent && r.hasSent {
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
	maxInt64 := int64(^uint64(0) >> 1)
	if p.InFlight && int64(p.Bytes) > maxInt64-r.state.bytesInFlight {
		return ErrMalformedPacket
	}
	if hasUnsent && len(r.unsentRanges) >= maxUnsentPacketRanges {
		// Stop recovery rather than forget a gap and accept an ACK for a packet
		// that was never sent. This can only be reached after repeated local
		// packet-number consumption without transmission.
		return ErrUnsentPacketHistoryLimit
	}
	r.largestSent, r.hasSent = p.Number, true
	switch p.ECNCodepoint {
	case 0x01:
		r.ecnSent[1]++
		if !r.ecnDisabled && r.ecnState == ECNTesting {
			r.ecnTestingSent++
		}
	case 0x02:
		r.ecnSent[0]++
		if !r.ecnDisabled && r.ecnState == ECNTesting {
			r.ecnTestingSent++
		}
	}
	r.trackECNMark(p.Number, p.ECNCodepoint)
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
		history := &congestionPacketHistory{
			sentAt: sent.SentAt, afterRTTSample: r.state.hasRTTSample,
			mtuProbe: sent.MTUProbe,
		}
		r.state.packetHistory = append(r.state.packetHistory, history)
		r.state.historyByPacket[sent] = history
	}
	return nil
}

func (r *Recovery) trackECNMark(number uint64, codepoint uint8) {
	if r == nil || r.ecnDisabled || codepoint != 0x01 && codepoint != 0x02 {
		return
	}
	if n := len(r.ecnPending); n > 0 {
		last := &r.ecnPending[n-1]
		if last.codepoint == codepoint && last.largest < MaxVarint && last.largest+1 == number {
			last.largest = number
			return
		}
	}
	if len(r.ecnPending) >= maxECNSentRanges {
		r.disableECN()
		return
	}
	r.ecnPending = append(r.ecnPending, ecnSentRange{
		smallest: number, largest: number, codepoint: codepoint,
	})
}

func (r *Recovery) acknowledgeECNMarks(ackRanges []AckRange) (newlyAcked [2]uint64) {
	if r == nil || r.ecnDisabled || len(r.ecnPending) == 0 {
		return newlyAcked
	}
	remaining := r.ecnScratch[:0]
	rangeLimitExceeded := false
	appendRemaining := func(current ecnSentRange) {
		if rangeLimitExceeded {
			return
		}
		if len(remaining) > 0 {
			last := &remaining[len(remaining)-1]
			if last.codepoint == current.codepoint && last.largest < MaxVarint && last.largest+1 == current.smallest {
				last.largest = current.largest
				return
			}
		}
		if len(remaining) >= maxECNSentRanges {
			rangeLimitExceeded = true
			return
		}
		remaining = append(remaining, current)
	}

	// ACK ranges are descending while ECN mark ranges are ascending. Keep a
	// cursor at the lowest ACK range that can still overlap the current mark
	// range; both cursors then move monotonically instead of rescanning every
	// ACK range for every ECN range.
	ackIndex := len(ackRanges) - 1
	for _, sent := range r.ecnPending {
		if rangeLimitExceeded {
			break
		}
		cursor := sent.smallest
		consumed := false
		for ackIndex >= 0 && ackRanges[ackIndex].Largest < cursor {
			ackIndex--
		}
		for i := ackIndex; i >= 0; i-- {
			if rangeLimitExceeded {
				break
			}
			ack := ackRanges[i]
			if ack.Smallest > sent.largest {
				break
			}
			lo := cursor
			if ack.Smallest > lo {
				lo = ack.Smallest
			}
			if lo > cursor {
				appendRemaining(ecnSentRange{smallest: cursor, largest: lo - 1, codepoint: sent.codepoint})
			}
			hi := sent.largest
			if ack.Largest < hi {
				hi = ack.Largest
			}
			newlyAcked[ecnIndex(sent.codepoint)] += hi - lo + 1
			if hi == sent.largest {
				consumed = true
				break
			}
			cursor = hi + 1
		}
		if !consumed && cursor <= sent.largest {
			appendRemaining(ecnSentRange{smallest: cursor, largest: sent.largest, codepoint: sent.codepoint})
		}
		for ackIndex >= 0 && ackRanges[ackIndex].Largest <= sent.largest {
			ackIndex--
		}
	}
	if rangeLimitExceeded {
		r.ecnScratch = remaining[:0]
		r.disableECN()
		return [2]uint64{}
	}
	previous := r.ecnPending
	r.ecnPending = remaining
	r.ecnScratch = previous[:0]
	return newlyAcked
}

func ecnIndex(codepoint uint8) int {
	if codepoint == 0x01 {
		return 1
	}
	return 0
}

func (r *Recovery) disableECN() {
	if r == nil {
		return
	}
	r.ecnState = ECNFailed
	r.ecnDisabled = true
	r.ecnAckedPending = [2]uint64{}
	r.ecnPending = nil
	r.ecnScratch = r.ecnScratch[:0]
}

func (r *Recovery) OnAck(frame Frame, receivedAt time.Time, appDataSpace bool) (RecoveryResult, error) {
	return r.onAck(frame, receivedAt, appDataSpace, true, true)
}

func (r *Recovery) onAck(frame Frame, receivedAt time.Time, appDataSpace, resetPTOBackoff, handshakeConfirmed bool) (RecoveryResult, error) {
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
	newlyAckedECN := r.acknowledgeECNMarks(frame.Ranges)
	ackedECNSinceReport := newlyAckedECN
	if !r.ecnDisabled {
		for i, count := range r.ecnAckedPending {
			if ^uint64(0)-ackedECNSinceReport[i] < count {
				ackedECNSinceReport[i] = ^uint64(0)
			} else {
				ackedECNSinceReport[i] += count
			}
		}
		r.ecnAckedPending = ackedECNSinceReport
	}
	var largestNewlyAcknowledgedNumber uint64
	var largestNewlyAcknowledgedSentAt time.Time
	hasLargestNewlyAcknowledged := false
	hasAckElicitingAcknowledgment := false
	ackRangeIndex := len(frame.Ranges) - 1
	for _, number := range r.order {
		for ackRangeIndex >= 0 && frame.Ranges[ackRangeIndex].Largest < number {
			ackRangeIndex--
		}
		if ackRangeIndex < 0 {
			break
		}
		ackRange := frame.Ranges[ackRangeIndex]
		if number < ackRange.Smallest {
			continue
		}
		packet, ok := r.sent[number]
		if !ok {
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
			ackDelay := time.Duration(1<<63 - 1)
			if frame.ACKDelay <= maxMicros {
				ackDelay = time.Duration(frame.ACKDelay<<r.state.ackDelayExponent) * time.Microsecond
			}
			if handshakeConfirmed && ackDelay > r.state.maxAckDelay {
				ackDelay = r.state.maxAckDelay
			}
			r.updateRTT(sample, ackDelay, appDataSpace)
		}
	}
	if r.state.bytesInFlight < 0 {
		r.state.bytesInFlight = 0
	}
	ackAdvancesLargest := !r.hasAcked || frame.Ranges[0].Largest > r.largestAcked
	if ackAdvancesLargest {
		r.largestAcked, r.hasAcked = frame.Ranges[0].Largest, true
		if hasLargestNewlyAcknowledged && largestNewlyAcknowledgedNumber == frame.Ranges[0].Largest {
			r.largestAckedSentAt = largestNewlyAcknowledgedSentAt
			r.hasLargestAckedSentAt = true
		}
	}
	if resetPTOBackoff && len(result.Acknowledged) > 0 {
		r.state.ptoCount = 0
	}
	if !r.ecnDisabled {
		markedPacketAcked := newlyAckedECN[0] != 0 || newlyAckedECN[1] != 0
		missingCounts := frame.Type != uint64(FrameAckECN) && markedPacketAcked
		invalid := missingCounts
		if frame.Type == uint64(FrameAckECN) {
			decreased := r.hasECN && (frame.ECN[0] < r.lastECN[0] || frame.ECN[1] < r.lastECN[1] || frame.ECN[2] < r.lastECN[2])
			totalECTSent := r.ecnSent[0]
			if ^uint64(0)-totalECTSent < r.ecnSent[1] {
				totalECTSent = ^uint64(0)
			} else {
				totalECTSent += r.ecnSent[1]
			}
			impossible := frame.ECN[0] > r.ecnSent[0] || frame.ECN[1] > r.ecnSent[1] ||
				frame.ECN[2] > totalECTSent
			insufficient := false
			if !decreased {
				var previous [3]uint64
				if r.hasECN {
					previous = r.lastECN
				}
				deltaECT0 := frame.ECN[0] - previous[0]
				deltaECT1 := frame.ECN[1] - previous[1]
				deltaCE := frame.ECN[2] - previous[2]
				insufficient = sumLessThan(deltaECT0, deltaCE, ackedECNSinceReport[0]) ||
					sumLessThan(deltaECT1, deltaCE, ackedECNSinceReport[1])
			}
			invalid = invalid || decreased || impossible || insufficient
		}
		if invalid {
			// Reordered ACKs can carry older cumulative counters. RFC 9000
			// §13.4.2.1 forbids failing ECN validation unless the ACK advances
			// the largest acknowledged packet number.
			if ackAdvancesLargest {
				r.disableECN()
			}
		} else if frame.Type == uint64(FrameAckECN) {
			if r.ecnState == ECNTesting && (ackedECNSinceReport[0] != 0 || ackedECNSinceReport[1] != 0) {
				r.ecnState = ECNCapable
			}
			if r.hasECN && frame.ECN[2] > r.lastECN[2] {
				// RFC 9002 §B.7 evaluates ECN congestion events using the send
				// time of the largest acknowledged packet, so repeated CE reports
				// for packets sent before recovery do not reduce cwnd again.
				if hasLargestNewlyAcknowledged && largestNewlyAcknowledgedNumber <= frame.Ranges[0].Largest {
					r.onCongestionLoss(&SentPacket{SentAt: largestNewlyAcknowledgedSentAt, InFlight: true}, receivedAt)
				} else if frame.Ranges[0].Largest == r.largestAcked && r.hasLargestAckedSentAt {
					r.onCongestionLoss(&SentPacket{SentAt: r.largestAckedSentAt, InFlight: true}, receivedAt)
				}
			}
			r.lastECN = frame.ECN
			r.hasECN = true
			r.ecnAckedPending = [2]uint64{}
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
		// PMTU probe loss indicates a size limit, not congestion. It still
		// leaves bytes in flight and contributes to PLPMTUD, but must not
		// reduce cwnd or count toward persistent congestion.
		if !packet.MTUProbe {
			r.onCongestionLoss(packet, now)
		}
		if !r.ecnDisabled && r.ecnState == ECNTesting && (packet.ECNCodepoint == 0x01 || packet.ECNCodepoint == 0x02) {
			r.ecnTestingLost++
			if r.ecnTestingSent >= 10 && r.ecnTestingLost >= r.ecnTestingSent {
				r.disableECN()
			}
		}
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
	delay := saturatingDurationAdd(base, base/8)
	if delay < TimerGranularity {
		return TimerGranularity
	}
	return delay
}

func sumLessThan(a, b, want uint64) bool {
	if a >= want {
		return false
	}
	return b < want-a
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
	r.state.rttVariance = weightedDuration(r.state.rttVariance, diff, 3, 1)
	r.state.smoothedRTT = weightedDuration(r.state.smoothedRTT, adjusted, 7, 1)
}

// weightedDuration computes (a*weightA+b*weightB)/(weightA+weightB) without
// overflowing the intermediate products. RTT state and weights are nonnegative.
func weightedDuration(a, b time.Duration, weightA, weightB int64) time.Duration {
	divisor := weightA + weightB
	a64, b64 := int64(a), int64(b)
	whole := a64/divisor*weightA + b64/divisor*weightB
	remainder := a64%divisor*weightA + b64%divisor*weightB
	return time.Duration(whole + remainder/divisor)
}

func saturatingDurationAdd(a, b time.Duration) time.Duration {
	maximum := time.Duration(1<<63 - 1)
	if b > 0 && a > maximum-b {
		return maximum
	}
	return a + b
}

func (r *Recovery) PTO(appDataSpace bool) time.Duration {
	if r == nil {
		return time.Second
	}
	srtt := r.state.smoothedRTT
	if srtt == 0 {
		srtt = DefaultInitialRTT
	}
	maximum := time.Duration(1<<63 - 1)
	variance := r.state.rttVariance
	if variance > maximum/4 {
		variance = maximum
	} else {
		variance *= 4
	}
	if variance < TimerGranularity {
		variance = TimerGranularity
	}
	pto := saturatingDurationAdd(srtt, variance)
	if appDataSpace {
		pto = saturatingDurationAdd(pto, r.state.maxAckDelay)
	}
	shift := r.state.ptoCount
	if shift > 16 {
		shift = 16
	}
	if pto > (maximum >> shift) {
		return maximum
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

// ResetPathState clears path-specific RTT, congestion, and in-flight packet
// tracking after a validated path change while preserving connection-wide
// packet-number and cumulative ECN baselines (RFC 9000 §9.4 / §13.4.2.1).
func (r *Recovery) ResetPathState(maxDatagramSize int) {
	if r == nil || r.state == nil {
		return
	}
	if maxDatagramSize < DefaultMaxDatagramSize {
		maxDatagramSize = DefaultMaxDatagramSize
	}
	if maxDatagramSize > MaxUDPPayloadSize {
		maxDatagramSize = MaxUDPPayloadSize
	}
	m := int64(maxDatagramSize)
	clear(r.sent)
	r.order = r.order[:0]
	r.hasAckEliciting = false
	r.lastAckEliciting = time.Time{}
	r.ecnDisabled = false
	r.ecnState = ECNTesting
	r.ecnTestingSent = 0
	r.ecnTestingLost = 0
	r.ecnAckedPending = [2]uint64{}
	r.ecnPending = nil
	r.ecnScratch = r.ecnScratch[:0]
	r.state.bytesInFlight = 0
	r.state.maxDatagramSize = m
	r.state.minRTT = 0
	r.state.latestRTT = 0
	r.state.smoothedRTT = DefaultInitialRTT
	r.state.rttVariance = DefaultInitialRTT / 2
	r.state.hasRTTSample = false
	r.state.cwnd = 10 * m
	r.state.ssthresh = int64(^uint64(0) >> 1)
	r.state.recoveryStart = time.Time{}
	r.state.ptoCount = 0
	r.state.avoidanceCredit = 0
	r.state.nextPacedSend = time.Time{}
	r.state.packetHistory = nil
	clear(r.state.historyByPacket)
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
	r.largestAckedSentAt = time.Time{}
	r.hasLargestAckedSentAt = false
	r.hasAckEliciting = false
	r.lastAckEliciting = time.Time{}
	r.ecnDisabled = false
	r.ecnState = ECNTesting
	r.ecnTestingSent = 0
	r.ecnTestingLost = 0
	r.ecnAckedPending = [2]uint64{}
	r.ecnPending = nil
	r.ecnScratch = r.ecnScratch[:0]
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
	intervalValue := float64(rtt) * float64(bytes) / (1.25 * float64(r.state.cwnd))
	interval := time.Duration(0)
	if intervalValue >= float64(50*time.Millisecond) {
		interval = 50 * time.Millisecond
	} else if intervalValue > 0 {
		interval = time.Duration(intervalValue)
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

// ECNMarkingEnabled reports whether ACK_ECN validation has disabled ECN for
// this packet-number space.
func (r *Recovery) ECNMarkingEnabled() bool {
	return r != nil && !r.ecnDisabled
}

// ECNState returns the current RFC 9000 §13.4.1 ECN validation state for this
// packet-number space.
func (r *Recovery) ECNState() ECNState {
	if r == nil {
		return ECNFailed
	}
	return r.ecnState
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
		r.state.cwnd = saturatingInt64Add(r.state.cwnd, int64(bytes))
		return
	}
	r.state.avoidanceCredit = saturatingInt64Add(r.state.avoidanceCredit, int64(bytes)*r.state.maxDatagramSize)
	if r.state.avoidanceCredit >= r.state.cwnd {
		increment := r.state.avoidanceCredit / r.state.cwnd
		r.state.cwnd = saturatingInt64Add(r.state.cwnd, increment)
		r.state.avoidanceCredit %= r.state.cwnd
	}
}

func saturatingInt64Add(a, b int64) int64 {
	maximum := int64(^uint64(0) >> 1)
	if b > 0 && a > maximum-b {
		return maximum
	}
	return a + b
}

func (r *Recovery) onCongestionLoss(packet *SentPacket, now time.Time) {
	if packet == nil || packet.MTUProbe || !packet.InFlight || !r.state.recoveryStart.IsZero() && !packet.SentAt.After(r.state.recoveryStart) {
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
		if packet.afterRTTSample && packet.status == congestionPacketLost && !packet.mtuProbe {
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
