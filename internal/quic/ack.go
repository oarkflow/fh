package quic

import (
	"time"
)

// MaxAckRanges bounds per-packet ACK encoding and retained receive history.
// Even worst-case 62-bit gaps fit comfortably in a minimum-size QUIC packet.
const MaxAckRanges = 32

// AckTracker retains a bounded, descending set of received packet-number
// ranges for one packet-number space.
type AckTracker struct {
	ranges            []AckRange
	largestReceivedAt time.Time
	ackEliciting      bool
	generation        uint64
}

func (a *AckTracker) Record(packetNumber uint64, ackEliciting bool, receivedAt time.Time) bool {
	if packetNumber > MaxVarint {
		return false
	}
	if ackEliciting {
		a.ackEliciting = true
		a.generation++
	}
	if len(a.ranges) == 0 {
		a.ranges = append(a.ranges, AckRange{Smallest: packetNumber, Largest: packetNumber})
		a.largestReceivedAt = receivedAt
		return true
	}
	largestBefore := a.ranges[0].Largest
	for i := range a.ranges {
		r := &a.ranges[i]
		if packetNumber >= r.Smallest && packetNumber <= r.Largest {
			return false
		}
	}
	insert := 0
	for insert < len(a.ranges) && a.ranges[insert].Largest > packetNumber {
		insert++
	}
	joinsHigher := insert > 0 && packetNumber < MaxVarint && packetNumber+1 == a.ranges[insert-1].Smallest
	joinsLower := insert < len(a.ranges) && packetNumber != MaxVarint && packetNumber == a.ranges[insert].Largest+1
	switch {
	case joinsHigher && joinsLower:
		a.ranges[insert-1].Smallest = a.ranges[insert].Smallest
		a.ranges = append(a.ranges[:insert], a.ranges[insert+1:]...)
	case joinsHigher:
		a.ranges[insert-1].Smallest = packetNumber
	case joinsLower:
		a.ranges[insert].Largest = packetNumber
	default:
		a.ranges = append(a.ranges, AckRange{})
		copy(a.ranges[insert+1:], a.ranges[insert:])
		a.ranges[insert] = AckRange{Smallest: packetNumber, Largest: packetNumber}
	}
	if packetNumber > largestBefore {
		a.largestReceivedAt = receivedAt
	}
	if len(a.ranges) > MaxAckRanges {
		a.ranges = a.ranges[:MaxAckRanges]
	}
	return true
}

func (a *AckTracker) Ranges() []AckRange {
	if a == nil {
		return nil
	}
	return append([]AckRange(nil), a.ranges...)
}

func (a *AckTracker) Consume() {
	if a != nil {
		a.ackEliciting = false
	}
}

func (a *AckTracker) Generation() uint64 {
	if a == nil {
		return 0
	}
	return a.generation
}

func (a *AckTracker) ConsumeIfGeneration(generation uint64) bool {
	if a == nil || a.generation != generation {
		return false
	}
	a.ackEliciting = false
	return true
}

func (a *AckTracker) ShouldAck() bool { return a != nil && a.ackEliciting }

func (a *AckTracker) AppendFrame(dst []byte, now time.Time, ackDelayExponent uint8, ecn *[3]uint64) ([]byte, error) {
	if a == nil || len(a.ranges) == 0 {
		return dst, ErrMalformedFrame
	}
	return AppendAckFrame(dst, a.ranges, now.Sub(a.largestReceivedAt), ackDelayExponent, ecn)
}

func AppendAckFrame(dst []byte, ranges []AckRange, delay time.Duration, ackDelayExponent uint8, ecn *[3]uint64) ([]byte, error) {
	if len(ranges) == 0 || ackDelayExponent > 20 {
		return dst, ErrMalformedFrame
	}
	for i, r := range ranges {
		if r.Smallest > r.Largest {
			return dst, ErrMalformedFrame
		}
		if i > 0 && ranges[i-1].Smallest <= r.Largest+1 {
			return dst, ErrMalformedFrame
		}
	}
	typ := uint64(FrameAck)
	if ecn != nil {
		typ = uint64(FrameAckECN)
	}
	var err error
	dst, err = AppendVarint(dst, typ)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, ranges[0].Largest)
	if err != nil {
		return dst, err
	}
	d := uint64(0)
	if delay > 0 {
		d = uint64(delay/time.Microsecond) >> ackDelayExponent
	}
	dst, err = AppendVarint(dst, d)
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, uint64(len(ranges)-1))
	if err != nil {
		return dst, err
	}
	dst, err = AppendVarint(dst, ranges[0].Largest-ranges[0].Smallest)
	if err != nil {
		return dst, err
	}
	for i := 1; i < len(ranges); i++ {
		gap := ranges[i-1].Smallest - ranges[i].Largest - 2
		dst, err = AppendVarint(dst, gap)
		if err != nil {
			return dst, err
		}
		dst, err = AppendVarint(dst, ranges[i].Largest-ranges[i].Smallest)
		if err != nil {
			return dst, err
		}
	}
	if ecn != nil {
		for _, count := range ecn {
			dst, err = AppendVarint(dst, count)
			if err != nil {
				return dst, err
			}
		}
	}
	return dst, nil
}
