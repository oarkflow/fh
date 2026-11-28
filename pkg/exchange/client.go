package exchange

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Client speaks the HTTP FHX/1 adapter. JSON is the default codec; set Codec
// to CodecBinary to opt in to the compact length-delimited encoding.
type Client struct {
	BaseURL       string
	HTTP          *http.Client
	Codec         Codec
	ChunkBytes    int
	MaxFrameBytes int
}

func NewClient(baseURL string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &Client{BaseURL: strings.TrimRight(baseURL, "/"), HTTP: httpClient, Codec: CodecJSON, ChunkBytes: 64 << 10, MaxFrameBytes: DefaultMaxFrameBytes}
}

type Session struct {
	mu          sync.Mutex
	Client      *Client
	ID          string
	Token       string
	Operation   string
	RequestHash string
	upload      []byte
	uploadFile  *os.File
	uploadSize  int64
	uploadTried bool
}

// NewSession creates a stable exchange ID and resume token and fingerprints
// the full upload. Retain the Session to retry an interrupted upload safely.
func (c *Client) NewSession(operation string, upload []byte) (*Session, error) {
	if c == nil || c.BaseURL == "" || operation == "" {
		return nil, fmt.Errorf("fhx: client URL and operation are required")
	}
	var idBytes [16]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return nil, err
	}
	var tokenBytes [32]byte
	if _, err := rand.Read(tokenBytes[:]); err != nil {
		return nil, err
	}
	return &Session{Client: c, ID: base64.RawURLEncoding.EncodeToString(idBytes[:]), Token: base64.RawURLEncoding.EncodeToString(tokenBytes[:]), Operation: operation, RequestHash: Fingerprint(upload), upload: append([]byte(nil), upload...), uploadSize: int64(len(upload))}, nil
}

// NewSessionFromReader hashes and spools an upload to a private temporary file.
// This keeps large replayable requests out of memory. Close the returned
// Session when it is no longer needed to remove the spool file.
func (c *Client) NewSessionFromReader(operation string, upload io.Reader, maxBytes int64) (*Session, error) {
	if c == nil || c.BaseURL == "" || operation == "" || upload == nil {
		return nil, fmt.Errorf("fhx: client URL, operation, and upload reader are required")
	}
	if maxBytes <= 0 {
		maxBytes = 64 << 20
	}
	f, err := os.CreateTemp("", "fhx-upload-*.tmp")
	if err != nil {
		return nil, err
	}
	cleanup := func(e error) (*Session, error) { _ = f.Close(); _ = os.Remove(f.Name()); return nil, e }
	if err = f.Chmod(0600); err != nil {
		return cleanup(err)
	}
	h := sha256.New()
	limited := io.LimitReader(upload, maxBytes)
	n, err := io.Copy(io.MultiWriter(f, h), limited)
	if err != nil {
		return cleanup(err)
	}
	if n == maxBytes {
		var extra [1]byte
		extraN, readErr := io.ReadFull(upload, extra[:])
		if extraN > 0 {
			return cleanup(ErrTooLarge)
		}
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return cleanup(readErr)
		}
	}
	var idBytes [16]byte
	if _, err = rand.Read(idBytes[:]); err != nil {
		return cleanup(err)
	}
	var tokenBytes [32]byte
	if _, err = rand.Read(tokenBytes[:]); err != nil {
		return cleanup(err)
	}
	return &Session{Client: c, ID: base64.RawURLEncoding.EncodeToString(idBytes[:]), Token: base64.RawURLEncoding.EncodeToString(tokenBytes[:]), Operation: operation, RequestHash: base64.RawURLEncoding.EncodeToString(h.Sum(nil)), uploadFile: f, uploadSize: n}, nil
}

// Close releases any private upload spool associated with the session.
func (s *Session) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uploadFile == nil {
		return nil
	}
	name := s.uploadFile.Name()
	err := s.uploadFile.Close()
	s.uploadFile = nil
	if removeErr := os.Remove(name); err == nil && !os.IsNotExist(removeErr) {
		err = removeErr
	}
	return err
}

// Upload sends the request stream. Recalling it with the same Session replays
// identical sequence numbers, allowing the server to resume after interruption.
func (s *Session) Upload(ctx context.Context) error {
	if s == nil {
		return fmt.Errorf("fhx: nil session")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Client == nil {
		return fmt.Errorf("fhx: nil session")
	}
	c := s.Client
	codec := c.Codec
	if codec == 0 {
		codec = CodecJSON
	}
	chunkSize := c.ChunkBytes
	if chunkSize <= 0 {
		chunkSize = 64 << 10
	}
	maxFrame := c.MaxFrameBytes
	if maxFrame <= 0 {
		maxFrame = DefaultMaxFrameBytes
	}
	// Bound client allocations even when callers misconfigure chunk size. JSON
	// expands payloads, so reserve at least half the frame for envelope overhead.
	chunkCap := min(DefaultMaxPayloadBytes, maxFrame/2)
	if chunkCap < 1 {
		return ErrTooLarge
	}
	chunkSize = min(chunkSize, chunkCap)
	// A newly-created session has no server record yet. Start with sequence 1
	// instead of probing it with HEAD; the server creates the record from OPEN.
	// On subsequent attempts, read the durable checkpoint so reconnects skip
	// chunks the server already accepted.
	next := uint64(1)
	if s.uploadTried {
		var err error
		next, err = s.uploadCheckpoint(ctx)
		if err != nil {
			return err
		}
	}
	s.uploadTried = true
	pr, pw := io.Pipe()
	go func() {
		write := func(f Frame) error { return EncodeFrame(pw, f, codec, maxFrame) }
		err := write(Frame{Version: Version, Type: FrameOpen, ExchangeID: s.ID, Operation: s.Operation, RequestHash: s.RequestHash, ResumeToken: s.Token})
		for offset, seq := int64(0), uint64(1); err == nil && offset < s.uploadSize; seq++ {
			end := min(offset+int64(chunkSize), s.uploadSize)
			payload := make([]byte, int(end-offset))
			if s.uploadFile != nil {
				_, err = s.uploadFile.ReadAt(payload, offset)
			} else {
				copy(payload, s.upload[int(offset):int(end)])
			}
			if err != nil {
				break
			}
			if seq >= next {
				err = write(Frame{Version: Version, Type: FrameData, ExchangeID: s.ID, Sequence: seq, Payload: payload})
			}
			offset = end
		}
		if err == nil {
			err = write(Frame{Version: Version, Type: FrameEnd, ExchangeID: s.ID})
		}
		_ = pw.CloseWithError(err)
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL, pr)
	if err != nil {
		_ = pr.CloseWithError(err)
		return err
	}
	req.Header.Set("Content-Type", codec.MediaType())
	resp, err := c.http().Do(req)
	if err != nil {
		_ = pr.CloseWithError(err)
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return responseError(resp)
	}
	f, err := DecodeFrame(bufio.NewReader(resp.Body), codec, maxFrame)
	if err != nil {
		return err
	}
	expectedCheckpoint := uint64(0)
	if s.uploadSize > 0 {
		expectedCheckpoint = uint64((s.uploadSize-1)/int64(chunkSize) + 1)
	}
	if f.Type != FrameAccept || f.ExchangeID != s.ID || f.ResumeToken != s.Token || f.Checkpoint != expectedCheckpoint {
		return ErrMalformed
	}
	return nil
}

func (s *Session) uploadCheckpoint(ctx context.Context) (uint64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.Client.BaseURL, nil)
	if err != nil {
		return 1, err
	}
	req.Header.Set(HeaderExchangeID, s.ID)
	req.Header.Set(HeaderResumeToken, s.Token)
	resp, err := s.Client.http().Do(req)
	if err != nil {
		return 1, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 1, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 1, responseError(resp)
	}
	next, err := strconv.ParseUint(resp.Header.Get(HeaderUploadNext), 10, 64)
	if err != nil || next < 1 {
		return 1, ErrMalformed
	}
	return next, nil
}

// Download resumes strictly after after. apply must finish processing a frame
// before returning nil; the returned cursor is the last successfully applied
// sequence and may be supplied again after a reconnect.
func (s *Session) Download(ctx context.Context, after uint64, apply func(context.Context, []byte) error) (uint64, error) {
	if s == nil || s.Client == nil || apply == nil {
		return after, fmt.Errorf("fhx: session and callback are required")
	}
	c := s.Client
	codec := c.Codec
	if codec == 0 {
		codec = CodecJSON
	}
	maxFrame := c.MaxFrameBytes
	if maxFrame <= 0 {
		maxFrame = DefaultMaxFrameBytes
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL, nil)
	if err != nil {
		return after, err
	}
	req.Header.Set("Accept", codec.MediaType())
	req.Header.Set(HeaderExchangeID, s.ID)
	req.Header.Set(HeaderResumeToken, s.Token)
	req.Header.Set(HeaderAfter, fmt.Sprint(after))
	resp, err := c.http().Do(req)
	if err != nil {
		return after, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return after, responseError(resp)
	}
	br := bufio.NewReader(resp.Body)
	cursor := after
	for {
		f, e := DecodeFrame(br, codec, maxFrame)
		if e == io.EOF {
			return cursor, io.ErrUnexpectedEOF
		}
		if e != nil {
			return cursor, e
		}
		if f.ExchangeID != s.ID {
			return cursor, ErrMalformed
		}
		switch f.Type {
		case FrameData:
			if f.Sequence <= cursor {
				continue
			}
			if f.Sequence != cursor+1 {
				return cursor, ErrSequenceGap
			}
			if e = apply(ctx, f.Payload); e != nil {
				return cursor, e
			}
			cursor = f.Sequence
		case FrameEnd:
			if f.Checkpoint != cursor {
				if f.Checkpoint > cursor {
					return cursor, ErrSequenceGap
				}
				return cursor, ErrMalformed
			}
			return cursor, nil
		case FrameCheckpoint:
			if f.Checkpoint != cursor {
				if f.Checkpoint > cursor {
					return cursor, ErrSequenceGap
				}
				return cursor, ErrMalformed
			}
			return cursor, nil
		case FrameError:
			return cursor, fmt.Errorf("fhx: %s: %s", f.ErrorCode, f.Error)
		default:
			return cursor, ErrMalformed
		}
	}
}

func (c *Client) http() *http.Client {
	if c.HTTP == nil {
		return http.DefaultClient
	}
	return c.HTTP
}
func responseError(r *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	return fmt.Errorf("fhx: HTTP %d: %s", r.StatusCode, strings.TrimSpace(string(b)))
}

// Fingerprint returns the URL-safe SHA-256 digest used by OPEN frames.
func Fingerprint(payload []byte) string {
	h := PayloadDigest(payload)
	return base64.RawURLEncoding.EncodeToString(h[:])
}

// MarshalFrames is a convenience for creating fixture and tool payloads.
func MarshalFrames(codec Codec, frames ...Frame) ([]byte, error) {
	var b bytes.Buffer
	for _, f := range frames {
		if err := EncodeFrame(&b, f, codec, DefaultMaxFrameBytes); err != nil {
			return nil, err
		}
	}
	return b.Bytes(), nil
}
