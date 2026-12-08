package quic

import "errors"

const DefaultMaxCryptoStreamBytes = 1 << 20

var (
	ErrCryptoStreamLimit = errors.New("quic: crypto stream exceeds configured limit")
	ErrCryptoStreamData  = errors.New("quic: conflicting crypto stream data")
)

// CryptoStream reassembles one QUIC CRYPTO stream. It retains the received
// prefix so retransmitted overlapping bytes can be checked for consistency.
type CryptoStream struct {
	data       []byte
	present    []byte
	contiguous int
	delivered  int
	limit      int
}

func NewCryptoStream(limit int) *CryptoStream {
	if limit <= 0 {
		limit = DefaultMaxCryptoStreamBytes
	}
	return &CryptoStream{limit: limit}
}

// Insert stores a CRYPTO frame and returns newly contiguous handshake bytes.
// The returned slice aliases the stream's backing storage and is valid until a
// later Insert grows that storage; callers should consume it synchronously.
func (s *CryptoStream) Insert(offset uint64, data []byte) ([]byte, error) {
	if s == nil || offset > uint64(s.limit) || uint64(len(data)) > uint64(s.limit)-offset {
		return nil, ErrCryptoStreamLimit
	}
	if len(data) == 0 {
		return nil, nil
	}
	end := int(offset) + len(data)
	if end > len(s.data) {
		newData := make([]byte, end)
		copy(newData, s.data)
		s.data = newData
		newPresent := make([]byte, end)
		copy(newPresent, s.present)
		s.present = newPresent
	}
	start := int(offset)
	for i, b := range data {
		at := start + i
		if s.present[at] != 0 && s.data[at] != b {
			return nil, ErrCryptoStreamData
		}
		s.data[at] = b
		s.present[at] = 1
	}
	for s.contiguous < len(s.present) && s.present[s.contiguous] != 0 {
		s.contiguous++
	}
	// QUIC-TLS requires the caller to pass only newly contiguous bytes. Track
	// the amount previously delivered separately from the extent received.
	if s.delivered > s.contiguous {
		return nil, ErrCryptoStreamData
	}
	ready := s.data[s.delivered:s.contiguous]
	s.delivered = s.contiguous
	return ready, nil
}

func (s *CryptoStream) Delivered() int {
	if s == nil {
		return 0
	}
	return s.delivered
}
