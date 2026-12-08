// Package quic contains fh's QUIC wire implementation. It intentionally has
// no dependency on an external QUIC stack.
package quic

import (
	"encoding/binary"
	"errors"
)

const MaxVarint uint64 = 1<<62 - 1

var ErrMalformedVarint = errors.New("quic: malformed variable-length integer")
var ErrVarintOverflow = errors.New("quic: variable-length integer overflow")

// AppendVarint appends an RFC 9000 variable-length integer in its shortest
// encoding. Values above 2^62-1 are rejected.
func AppendVarint(dst []byte, value uint64) ([]byte, error) {
	switch {
	case value < 1<<6:
		return append(dst, byte(value)), nil
	case value < 1<<14:
		return binary.BigEndian.AppendUint16(dst, uint16(value)|0x4000), nil
	case value < 1<<30:
		return binary.BigEndian.AppendUint32(dst, uint32(value)|0x80000000), nil
	case value <= MaxVarint:
		return binary.BigEndian.AppendUint64(dst, value|0xc000000000000000), nil
	default:
		return dst, ErrVarintOverflow
	}
}

// ReadVarint decodes one RFC 9000 variable-length integer and returns the
// unconsumed input. It rejects truncated encodings and non-minimal encodings,
// which are not canonical on the wire.
func ReadVarint(src []byte) (value uint64, rest []byte, err error) {
	if len(src) == 0 {
		return 0, src, ErrMalformedVarint
	}
	n := 1 << (src[0] >> 6)
	if len(src) < n {
		return 0, src, ErrMalformedVarint
	}
	switch n {
	case 1:
		value = uint64(src[0] & 0x3f)
	case 2:
		value = uint64(binary.BigEndian.Uint16(src[:2]) & 0x3fff)
	case 4:
		value = uint64(binary.BigEndian.Uint32(src[:4]) & 0x3fffffff)
	case 8:
		value = binary.BigEndian.Uint64(src[:8]) & MaxVarint
	}
	if (n == 2 && value < 1<<6) || (n == 4 && value < 1<<14) || (n == 8 && value < 1<<30) {
		return 0, src, ErrMalformedVarint
	}
	return value, src[n:], nil
}

func consumeVarint(src []byte, dst *uint64) ([]byte, error) {
	v, rest, err := ReadVarint(src)
	if err != nil {
		return src, err
	}
	*dst = v
	return rest, nil
}
