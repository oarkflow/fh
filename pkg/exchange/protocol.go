// Package exchange implements the transport-independent FHX/1 exchange
// protocol. It deliberately contains no HTTP or framework dependencies.
package exchange

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
)

const (
	Version                = 1
	MediaTypeJSON          = "application/fhx+json"
	MediaTypeNDJSON        = "application/fhx+ndjson"
	MediaTypeBinary        = "application/fhx"
	HeaderExchangeID       = "FH-Exchange-ID"
	HeaderResumeToken      = "FH-Resume-Token"
	HeaderAfter            = "FH-After"
	HeaderUploadNext       = "FH-Upload-Next"
	DefaultMaxFrameBytes   = 1 << 20
	MaxAllowedFrameBytes   = 2 << 20
	DefaultMaxPayloadBytes = 1 << 20
)

type Direction uint8

const (
	Upload Direction = iota + 1
	Download
)

type FrameType uint8

const (
	FrameOpen FrameType = iota + 1
	FrameAccept
	FrameData
	FrameCheckpoint
	FrameEnd
	FrameError
	FrameCancel
)

type Frame struct {
	Version     int       `json:"v"`
	Type        FrameType `json:"type"`
	ExchangeID  string    `json:"id,omitempty"`
	Operation   string    `json:"op,omitempty"`
	RequestHash string    `json:"hash,omitempty"`
	Sequence    uint64    `json:"seq,omitempty"`
	Checkpoint  uint64    `json:"checkpoint,omitempty"`
	ResumeToken string    `json:"resume,omitempty"`
	Payload     []byte    `json:"payload,omitempty"`
	ErrorCode   string    `json:"code,omitempty"`
	Error       string    `json:"error,omitempty"`
}

var (
	ErrMalformed          = errors.New("fhx: malformed frame")
	ErrUnsupportedVersion = errors.New("fhx: unsupported protocol version")
	ErrTooLarge           = errors.New("fhx: frame exceeds limit")
	ErrNotFound           = errors.New("fhx: exchange not found")
	ErrOwnerMismatch      = errors.New("fhx: exchange owner mismatch")
	ErrConflict           = errors.New("fhx: sequence or exchange conflict")
	ErrSequenceGap        = errors.New("fhx: sequence gap")
	ErrExpired            = errors.New("fhx: exchange expired")
	ErrResumeUnavailable  = errors.New("fhx: resume checkpoint unavailable")
)

type Codec uint8

const (
	CodecJSON Codec = iota + 1
	CodecBinary
)

func (c Codec) MediaType() string {
	if c == CodecBinary {
		return MediaTypeBinary
	}
	return MediaTypeJSON
}

func EncodeFrame(w io.Writer, f Frame, codec Codec, max int) error {
	if max <= 0 {
		max = DefaultMaxFrameBytes
	}
	if max > MaxAllowedFrameBytes {
		max = MaxAllowedFrameBytes
	}
	if f.Version == 0 {
		f.Version = Version
	}
	if codec != CodecJSON && codec != CodecBinary {
		return ErrMalformed
	}
	if err := validateFrame(f, max); err != nil {
		return err
	}
	var b []byte
	var err error
	if codec == CodecBinary {
		b, err = marshalBinary(f)
	} else {
		b, err = json.Marshal(f)
	}
	if err != nil {
		return err
	}
	if codec == CodecJSON {
		b = append(b, '\n')
	}
	if len(b) > max {
		return ErrTooLarge
	}
	for len(b) > 0 {
		n, writeErr := w.Write(b)
		if n < 0 || n > len(b) {
			return fmt.Errorf("fhx: invalid writer count %d", n)
		}
		if writeErr != nil {
			return writeErr
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// DecodeFrame reads one frame. For JSON streams, pass the same *bufio.Reader
// to every call so buffered bytes from following frames are retained.
func DecodeFrame(r io.Reader, codec Codec, max int) (Frame, error) {
	if max <= 0 {
		max = DefaultMaxFrameBytes
	}
	if max > MaxAllowedFrameBytes {
		max = MaxAllowedFrameBytes
	}
	var f Frame
	if codec != CodecJSON && codec != CodecBinary {
		return f, ErrMalformed
	}
	if codec == CodecBinary {
		b, err := readBinary(r, max)
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return f, ErrMalformed
			}
			return f, err
		}
		f, err = unmarshalBinary(b)
		if err != nil {
			return Frame{}, err
		}
	} else {
		br, ok := r.(*bufio.Reader)
		if !ok {
			br = bufio.NewReader(r)
		}
		line, err := readJSONLine(br, max)
		if err != nil && !(errors.Is(err, io.EOF) && len(line) > 0) {
			return f, err
		}
		if len(line) > max {
			return f, ErrTooLarge
		}
		dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(line)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&f); err != nil {
			return Frame{}, fmt.Errorf("%w: %v", ErrMalformed, err)
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			if err == nil {
				return Frame{}, fmt.Errorf("%w: multiple values in one line", ErrMalformed)
			}
			return Frame{}, fmt.Errorf("%w: trailing data: %v", ErrMalformed, err)
		}
		canonical, err := json.Marshal(f)
		if err != nil {
			return Frame{}, err
		}
		if !bytes.Equal(canonical, bytes.TrimSpace(line)) {
			return Frame{}, fmt.Errorf("%w: non-canonical JSON", ErrMalformed)
		}
	}
	if err := validateFrame(f, max); err != nil {
		return Frame{}, err
	}
	return f, nil
}

func readJSONLine(r *bufio.Reader, max int) ([]byte, error) {
	line := make([]byte, 0, min(max, 4096))
	for {
		part, err := r.ReadSlice('\n')
		if len(part) > max-len(line) {
			return nil, ErrTooLarge
		}
		line = append(line, part...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return line, err
	}
}

func validateFrame(f Frame, max int) error {
	if f.Version != Version {
		return ErrUnsupportedVersion
	}
	if f.Type < FrameOpen || f.Type > FrameCancel {
		return fmt.Errorf("%w: invalid type %d", ErrMalformed, f.Type)
	}
	if len(f.ExchangeID) > 128 || len(f.Operation) > 256 || len(f.RequestHash) > 128 || len(f.ResumeToken) > 512 {
		return fmt.Errorf("%w: string field exceeds limit", ErrMalformed)
	}
	if len(f.ErrorCode) > 128 || len(f.Error) > 4096 {
		return fmt.Errorf("%w: error field exceeds limit", ErrMalformed)
	}
	if len(f.Payload) > DefaultMaxPayloadBytes || len(f.Payload) > max {
		return ErrTooLarge
	}
	return nil
}

var binaryMagic = [4]byte{'F', 'H', 'X', '1'}

func marshalBinary(f Frame) ([]byte, error) {
	b := make([]byte, 0, 64+len(f.Payload))
	b = append(b, binaryMagic[:]...)
	b = append(b, byte(f.Version), byte(f.Type))
	for _, s := range []string{f.ExchangeID, f.Operation, f.RequestHash, f.ResumeToken, f.ErrorCode, f.Error} {
		if len(s) > 65535 {
			return nil, ErrTooLarge
		}
		var n [2]byte
		binary.BigEndian.PutUint16(n[:], uint16(len(s)))
		b = append(b, n[:]...)
		b = append(b, s...)
	}
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], f.Sequence)
	b = append(b, n[:]...)
	binary.BigEndian.PutUint64(n[:], f.Checkpoint)
	b = append(b, n[:]...)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(f.Payload)))
	b = append(b, l[:]...)
	b = append(b, f.Payload...)
	return b, nil
}
func unmarshalBinary(b []byte) (Frame, error) {
	var f Frame
	if len(b) < 6 || !bytes.Equal(b[:4], binaryMagic[:]) {
		return f, ErrMalformed
	}
	f.Version = int(b[4])
	f.Type = FrameType(b[5])
	i := 6
	str := func() (string, error) {
		if i+2 > len(b) {
			return "", ErrMalformed
		}
		n := int(binary.BigEndian.Uint16(b[i : i+2]))
		i += 2
		if i+n > len(b) {
			return "", ErrMalformed
		}
		s := string(b[i : i+n])
		i += n
		return s, nil
	}
	var err error
	if f.ExchangeID, err = str(); err != nil {
		return f, err
	}
	if f.Operation, err = str(); err != nil {
		return f, err
	}
	if f.RequestHash, err = str(); err != nil {
		return f, err
	}
	if f.ResumeToken, err = str(); err != nil {
		return f, err
	}
	if f.ErrorCode, err = str(); err != nil {
		return f, err
	}
	if f.Error, err = str(); err != nil {
		return f, err
	}
	if i+20 > len(b) {
		return f, ErrMalformed
	}
	f.Sequence = binary.BigEndian.Uint64(b[i : i+8])
	i += 8
	f.Checkpoint = binary.BigEndian.Uint64(b[i : i+8])
	i += 8
	n := uint64(binary.BigEndian.Uint32(b[i : i+4]))
	i += 4
	if n > uint64(len(b)-i) || i+int(n) != len(b) {
		return f, ErrMalformed
	}
	f.Payload = append([]byte(nil), b[i:]...)
	return f, nil
}
func readBinary(r io.Reader, max int) ([]byte, error) {
	var hdr [6]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	if !bytes.Equal(hdr[:4], binaryMagic[:]) {
		return nil, ErrMalformed
	}
	b := append([]byte(nil), hdr[:]...)
	for j := 0; j < 6; j++ {
		var h [2]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return nil, ErrMalformed
		}
		b = append(b, h[:]...)
		n := int(binary.BigEndian.Uint16(h[:]))
		if len(b)+n > max {
			return nil, ErrTooLarge
		}
		x := make([]byte, n)
		if _, err := io.ReadFull(r, x); err != nil {
			return nil, ErrMalformed
		}
		b = append(b, x...)
	}
	var tail [20]byte
	if _, err := io.ReadFull(r, tail[:]); err != nil {
		return nil, ErrMalformed
	}
	b = append(b, tail[:]...)
	n := uint64(binary.BigEndian.Uint32(tail[16:20]))
	if n > uint64(max) || uint64(len(b))+n > uint64(max) {
		return nil, ErrTooLarge
	}
	p := make([]byte, int(n))
	if _, err := io.ReadFull(r, p); err != nil {
		return nil, ErrMalformed
	}
	b = append(b, p...)
	return b, nil
}

func PayloadDigest(payload []byte) [32]byte { return sha256.Sum256(payload) }

func TokenHash(token string) [32]byte { return sha256.Sum256([]byte(token)) }
func EqualToken(a, b [32]byte) bool   { return subtle.ConstantTimeCompare(a[:], b[:]) == 1 }

// Checkpoint tracks the next expected sequence and last contiguous committed sequence.
type Checkpoint struct {
	Next uint64 `json:"next"`
}

func (c Checkpoint) HasCommitted() bool { return c.Next > 1 }
func (c Checkpoint) LastCommitted() uint64 {
	if c.Next == 0 {
		return 0
	}
	return c.Next - 1
}

// Store persists accepted exchange chunks and their directional checkpoints.
// CommitDownload must append the full response and mark the exchange complete
// atomically so retries can replay a committed result without rerunning work.
type Store interface {
	Create(context.Context, Record) error
	Get(context.Context, string, string) (Record, error)
	Append(context.Context, string, string, Direction, uint64, []byte) (Checkpoint, error)
	AppendBatch(context.Context, string, string, Direction, uint64, [][]byte) (Checkpoint, error)
	CommitDownload(context.Context, string, string, uint64, [][]byte) (Checkpoint, error)
	Read(context.Context, string, string, Direction, uint64, int) ([]Chunk, Checkpoint, error)
	EndUpload(context.Context, string, string) error
	Delete(context.Context, string, string) error
	PurgeExpired(context.Context, time.Time) (int, error)
	Close() error
}

type Record struct {
	ID              string     `json:"id"`
	Owner           string     `json:"owner"`
	Operation       string     `json:"operation"`
	Route           string     `json:"route,omitempty"`
	RequestHash     string     `json:"request_hash"`
	CreatedAt       time.Time  `json:"created_at"`
	ExpiresAt       time.Time  `json:"expires_at"`
	Complete        bool       `json:"complete"`
	UploadEnded     bool       `json:"upload_ended"`
	ResumeTokenHash [32]byte   `json:"resume_token_hash"`
	Upload          Checkpoint `json:"upload"`
	Download        Checkpoint `json:"download"`
	Chunks          []Chunk    `json:"chunks"`
}
type Chunk struct {
	Direction Direction `json:"direction"`
	Sequence  uint64    `json:"sequence"`
	Digest    [32]byte  `json:"digest"`
	Payload   []byte    `json:"payload"`
}

func (r Record) Validate(now time.Time) error {
	if !validID(r.ID) || r.Owner == "" || len(r.Owner) > 512 || r.Operation == "" || len(r.Operation) > 256 || len(r.Route) > 2048 || len(r.RequestHash) > 128 || r.CreatedAt.IsZero() || r.ExpiresAt.IsZero() || !r.ExpiresAt.After(r.CreatedAt) || r.Complete && !r.UploadEnded {
		return ErrMalformed
	}
	if !now.Before(r.ExpiresAt) {
		return ErrExpired
	}
	if r.Upload.Next > math.MaxInt64 || r.Download.Next > math.MaxInt64 {
		return ErrMalformed
	}
	expected := map[Direction]uint64{Upload: 1, Download: 1}
	for _, chunk := range r.Chunks {
		if chunk.Direction != Upload && chunk.Direction != Download {
			return ErrMalformed
		}
		if chunk.Sequence != expected[chunk.Direction] || chunk.Digest != PayloadDigest(chunk.Payload) {
			return ErrMalformed
		}
		expected[chunk.Direction]++
	}
	if r.Upload.Next != expected[Upload] || r.Download.Next != expected[Download] {
		return ErrMalformed
	}
	return nil
}
func validID(s string) bool {
	if len(s) < 8 || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// StreamToken creates an opaque, URL-safe token from random bytes. Callers
// should persist only a hash of this token when adding an authenticated adapter.
func StreamToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
