package http3

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/oarkflow/fh/internal/quic"
)

const DefaultPriorityUrgency uint8 = 3

// StreamPriority represents an RFC 9218 extensible HTTP priority.
// Urgency ranges from 0 (highest) to 7 (lowest), defaulting to 3.
type StreamPriority struct {
	Urgency     uint8
	Incremental bool
}

// DefaultStreamPriority returns the RFC 9218 default priority (u=3, i=false).
func DefaultStreamPriority() StreamPriority {
	return StreamPriority{Urgency: DefaultPriorityUrgency, Incremental: false}
}

// ParsePriority parses an RFC 9218 Priority HTTP header / PRIORITY_UPDATE
// field value (e.g. "u=1, i" or "u=0, i=?0"). Unknown or malformed members
// fall back conservatively per RFC 9218 §4.
func ParsePriority(fieldValue string) StreamPriority {
	p := DefaultStreamPriority()
	if strings.TrimSpace(fieldValue) == "" {
		return p
	}
	for _, part := range strings.Split(fieldValue, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		key, val, hasEq := strings.Cut(item, "=")
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if idx := strings.IndexByte(key, ';'); idx >= 0 {
			key = strings.TrimSpace(key[:idx])
		}
		if idx := strings.IndexByte(val, ';'); idx >= 0 {
			val = strings.TrimSpace(val[:idx])
		}
		switch key {
		case "u":
			if hasEq {
				if n, err := strconv.Atoi(val); err == nil && n >= 0 && n <= 7 {
					p.Urgency = uint8(n)
				}
			}
		case "i":
			if !hasEq || val == "?1" {
				p.Incremental = true
			} else if val == "?0" {
				p.Incremental = false
			}
		}
	}
	return p
}

// String formats the priority as an RFC 9218 Priority field value.
func (p StreamPriority) String() string {
	u := p.Urgency
	if u > 7 {
		u = 7
	}
	if p.Incremental {
		return fmt.Sprintf("u=%d, i", u)
	}
	return fmt.Sprintf("u=%d", u)
}

// AppendPriorityUpdateFrame encodes an RFC 9218 PRIORITY_UPDATE frame for a
// request stream (FramePriorityUpdateRequest).
func AppendPriorityUpdateFrame(dst []byte, streamID uint64, p StreamPriority) ([]byte, error) {
	if streamID > quic.MaxVarint || streamID&0x03 != 0 {
		return nil, ErrHTTP3ID
	}
	payload, err := quic.AppendVarint(nil, streamID)
	if err != nil {
		return nil, err
	}
	payload = append(payload, p.String()...)
	return AppendFrame(dst, FramePriorityUpdateRequest, payload)
}

// PriorityScheduler tracks per-stream RFC 9218 priorities and orders runnable
// streams by urgency (0..7) with round-robin fairness for incremental streams.
type PriorityScheduler struct {
	mu      sync.RWMutex
	streams map[uint64]StreamPriority
	rrTick  uint64
}

// NewPriorityScheduler creates a new RFC 9218 stream priority scheduler.
func NewPriorityScheduler() *PriorityScheduler {
	return &PriorityScheduler{
		streams: make(map[uint64]StreamPriority),
	}
}

// Set records or updates the RFC 9218 priority for streamID.
func (s *PriorityScheduler) Set(streamID uint64, p StreamPriority) {
	if s == nil {
		return
	}
	if p.Urgency > 7 {
		p.Urgency = 7
	}
	s.mu.Lock()
	s.streams[streamID] = p
	s.mu.Unlock()
}

// Get returns the effective priority for streamID (defaulting to u=3, i=false).
func (s *PriorityScheduler) Get(streamID uint64) StreamPriority {
	if s == nil {
		return DefaultStreamPriority()
	}
	s.mu.RLock()
	p, ok := s.streams[streamID]
	s.mu.RUnlock()
	if !ok {
		return DefaultStreamPriority()
	}
	return p
}

// Delete removes priority state for a closed/reset stream.
func (s *PriorityScheduler) Delete(streamID uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.streams, streamID)
	s.mu.Unlock()
}

// Order returns a prioritized copy of streamIDs ordered by ascending urgency
// (0 = highest) and deterministic round-robin rotation across incremental
// streams sharing the same urgency.
func (s *PriorityScheduler) Order(streamIDs []uint64) []uint64 {
	if len(streamIDs) <= 1 {
		return append([]uint64(nil), streamIDs...)
	}
	out := append([]uint64(nil), streamIDs...)
	s.mu.Lock()
	tick := s.rrTick
	s.rrTick++
	prio := make(map[uint64]StreamPriority, len(out))
	for _, id := range out {
		if p, ok := s.streams[id]; ok {
			prio[id] = p
		} else {
			prio[id] = DefaultStreamPriority()
		}
	}
	s.mu.Unlock()

	sort.SliceStable(out, func(i, j int) bool {
		pi := prio[out[i]]
		pj := prio[out[j]]
		if pi.Urgency != pj.Urgency {
			return pi.Urgency < pj.Urgency
		}
		// Non-incremental streams run sequentially in stream-ID order ahead of
		// or alongside incremental streams; incremental streams rotate by tick.
		if pi.Incremental != pj.Incremental {
			return !pi.Incremental
		}
		if pi.Incremental && pj.Incremental {
			ri := (out[i]/4 + tick) % uint64(len(out))
			rj := (out[j]/4 + tick) % uint64(len(out))
			if ri != rj {
				return ri < rj
			}
		}
		return out[i] < out[j]
	})
	return out
}
