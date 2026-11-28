package fh

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	fhx "github.com/oarkflow/fh/pkg/exchange"
)

// ExchangeHandler runs after an upload has been committed. It receives the
// operation name, the complete replayable upload body, and a writer for the
// durable download stream. Handlers should make side effects idempotent: an
// interrupted process may cause an unfinished operation to be invoked again.
type ExchangeHandler func(context.Context, string, io.Reader, io.Writer) error

// ExchangeConfig configures an opt-in FHX/1 HTTP endpoint.
type ExchangeConfig struct {
	Store            fhx.Store
	Owner            func(Ctx) string
	TTL              time.Duration
	ChunkBytes       int
	MaxUploadBytes   int64
	MaxDownloadBytes int64
	MaxFrameBytes    int
}

// Exchange installs POST (open/upload) and GET (resume/download) routes at
// path. Owner is required so resume IDs and tokens are bound to an authenticated
// principal; applications may return a stable anonymous scope explicitly.
func (a *App) Exchange(path string, cfg ExchangeConfig, handler ExchangeHandler) *App {
	if cfg.Owner == nil {
		panic("fh: Exchange requires an Owner function")
	}
	if handler == nil {
		panic("fh: Exchange requires a handler")
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 24 * time.Hour
	}
	if cfg.ChunkBytes <= 0 {
		cfg.ChunkBytes = 64 << 10
	}
	if cfg.MaxUploadBytes <= 0 {
		cfg.MaxUploadBytes = 2 << 20
	}
	if cfg.MaxDownloadBytes <= 0 {
		cfg.MaxDownloadBytes = 4 << 20
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = fhx.DefaultMaxFrameBytes
	}
	if cfg.MaxFrameBytes > fhx.MaxAllowedFrameBytes {
		cfg.MaxFrameBytes = fhx.MaxAllowedFrameBytes
	}
	if cfg.MaxFrameBytes < 1024 {
		cfg.MaxFrameBytes = 1024
	}
	chunkLimit := min(fhx.DefaultMaxPayloadBytes, cfg.MaxFrameBytes/2)
	cfg.ChunkBytes = min(cfg.ChunkBytes, chunkLimit)
	if cfg.Store == nil {
		cfg.Store = fhx.NewMemoryStore(fhx.StoreLimits{MaxExchangeBytes: exchangeMemoryBudget(cfg.MaxUploadBytes, cfg.MaxDownloadBytes)})
	}
	state := &exchangeHTTPState{cfg: cfg, handler: handler}
	a.Post(path, state.upload)
	a.Get(path, state.download)
	a.Head(path, state.status)
	a.Delete(path, state.cancel)
	return a
}

func exchangeMemoryBudget(upload, download int64) int64 {
	maxInt64 := int64(^uint64(0) >> 1)
	if download > maxInt64-upload {
		return maxInt64
	}
	bytes := upload + download
	const metadataAllowance = int64(5 << 20)
	if bytes > maxInt64-metadataAllowance {
		return maxInt64
	}
	return bytes + metadataAllowance
}

type exchangeHTTPState struct {
	cfg     ExchangeConfig
	handler ExchangeHandler
	lockMu  sync.Mutex
	locks   map[string]*exchangeRunLock
}
type exchangeRunLock struct {
	mu   chan struct{}
	refs int
}

func (s *exchangeHTTPState) lockExchange(ctx context.Context, id string) (func(), error) {
	s.lockMu.Lock()
	if s.locks == nil {
		s.locks = make(map[string]*exchangeRunLock)
	}
	l := s.locks[id]
	if l == nil {
		l = &exchangeRunLock{mu: make(chan struct{}, 1)}
		s.locks[id] = l
	}
	l.refs++
	s.lockMu.Unlock()
	dropRef := func() {
		s.lockMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(s.locks, id)
		}
		s.lockMu.Unlock()
	}
	select {
	case l.mu <- struct{}{}:
	case <-ctx.Done():
		dropRef()
		return nil, ctx.Err()
	}
	return func() {
		<-l.mu
		dropRef()
	}, nil
}

func exchangeCodec(contentType string) (fhx.Codec, error) {
	if strings.TrimSpace(contentType) == "" {
		return fhx.CodecJSON, nil
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return 0, NewHTTPError(StatusUnsupportedMediaType, "FHX_CONTENT_TYPE", "Unsupported FHX content type")
	}
	switch strings.ToLower(mediaType) {
	case fhx.MediaTypeBinary:
		return fhx.CodecBinary, nil
	case fhx.MediaTypeJSON, fhx.MediaTypeNDJSON:
		return fhx.CodecJSON, nil
	default:
		return 0, NewHTTPError(StatusUnsupportedMediaType, "FHX_CONTENT_TYPE", "Unsupported FHX content type")
	}
}

func exchangeAcceptCodec(accept string) fhx.Codec {
	jsonQuality, binaryQuality := 0.0, 0.0
	for _, item := range strings.Split(accept, ",") {
		mediaType, params, err := mime.ParseMediaType(strings.TrimSpace(item))
		if err != nil {
			continue
		}
		q := 1.0
		if raw, ok := params["q"]; ok {
			if parsed, parseErr := strconv.ParseFloat(raw, 64); parseErr != nil || parsed <= 0 || parsed > 1 {
				q = 0
			} else {
				q = parsed
			}
		}
		switch strings.ToLower(mediaType) {
		case fhx.MediaTypeBinary:
			binaryQuality = max(binaryQuality, q)
		case fhx.MediaTypeJSON, fhx.MediaTypeNDJSON:
			jsonQuality = max(jsonQuality, q)
		}
	}
	if binaryQuality > jsonQuality && binaryQuality > 0 {
		return fhx.CodecBinary
	}
	return fhx.CodecJSON
}

func (s *exchangeHTTPState) upload(c Ctx) error {
	codec, codecErr := exchangeCodec(c.Get("Content-Type"))
	if codecErr != nil {
		return codecErr
	}
	owner := s.cfg.Owner(c)
	if owner == "" {
		return NewHTTPError(StatusUnauthorized, "FHX_OWNER_REQUIRED", "Authenticated exchange owner is required")
	}
	var id, token, op, hash string
	opened, ended := false, false
	cancelled := false
	var uploadBytes int64
	var frameErr error
	err := c.StreamBody(func(body io.Reader) error {
		br := bufio.NewReader(body)
		for {
			f, err := fhx.DecodeFrame(br, codec, s.cfg.MaxFrameBytes)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("decode frame: %w", err)
			}
			if !opened {
				if f.Type != fhx.FrameOpen || f.ExchangeID == "" || f.Operation == "" || f.RequestHash == "" || f.ResumeToken == "" {
					return fmt.Errorf("%w: invalid OPEN frame", fhx.ErrMalformed)
				}
				id, token, op, hash = f.ExchangeID, f.ResumeToken, f.Operation, f.RequestHash
				if len(token) > 512 {
					return fhx.ErrMalformed
				}
				r := fhx.Record{ID: id, Owner: owner, Operation: op, Route: c.Path(), RequestHash: hash, CreatedAt: time.Now().UTC(), ExpiresAt: time.Now().Add(s.cfg.TTL).UTC(), Upload: fhx.Checkpoint{Next: 1}, Download: fhx.Checkpoint{Next: 1}, ResumeTokenHash: fhx.TokenHash(token)}
				existing, getErr := s.cfg.Store.Get(c.Context(), id, owner)
				if getErr == nil {
					if existing.Operation != op || existing.Route != r.Route || existing.RequestHash != hash || !fhx.EqualToken(existing.ResumeTokenHash, fhx.TokenHash(token)) {
						return fhx.ErrConflict
					}
					prior, _, readErr := s.cfg.Store.Read(c.Context(), id, owner, fhx.Upload, 0, 0)
					if readErr != nil {
						return readErr
					}
					for _, chunk := range prior {
						uploadBytes += int64(len(chunk.Payload))
					}
				} else if errors.Is(getErr, fhx.ErrNotFound) {
					if err = s.cfg.Store.Create(c.Context(), r); err != nil {
						return err
					}
				} else {
					return getErr
				}
				opened = true
				continue
			}
			if f.ExchangeID != id {
				return fhx.ErrConflict
			}
			switch f.Type {
			case fhx.FrameData:
				if ended {
					return fhx.ErrConflict
				}
				if f.Sequence < 1 {
					return fhx.ErrSequenceGap
				}
				record, getErr := s.cfg.Store.Get(c.Context(), id, owner)
				if getErr != nil {
					return getErr
				}
				if f.Sequence == record.Upload.Next {
					if record.UploadEnded {
						return fhx.ErrConflict
					}
					uploadBytes += int64(len(f.Payload))
					if uploadBytes > s.cfg.MaxUploadBytes {
						return fhx.ErrTooLarge
					}
				}
				if _, err = s.cfg.Store.Append(c.Context(), id, owner, fhx.Upload, f.Sequence, f.Payload); err != nil {
					return err
				}
			case fhx.FrameEnd:
				if ended {
					return fhx.ErrConflict
				}
				ended = true
				if err = s.cfg.Store.EndUpload(c.Context(), id, owner); err != nil {
					return err
				}
			case fhx.FrameCancel:
				if err = s.cfg.Store.Delete(c.Context(), id, owner); err != nil {
					return err
				}
				cancelled = true
				return nil
			default:
				return fhx.ErrMalformed
			}
		}
	})
	if err != nil {
		frameErr = err
	}
	if frameErr != nil {
		return exchangeHTTPError(c, frameErr)
	}
	if cancelled {
		return c.SendStatus(StatusNoContent)
	}
	if !opened {
		return exchangeHTTPError(c, fhx.ErrMalformed)
	}
	if !ended {
		return exchangeHTTPError(c, fhx.ErrMalformed)
	}
	if err = s.run(c.Context(), id, owner); err != nil {
		return exchangeHTTPError(c, err)
	}
	r, err := s.cfg.Store.Get(c.Context(), id, owner)
	if err != nil {
		return exchangeHTTPError(c, err)
	}
	if r.Upload.Next == 0 {
		return exchangeHTTPError(c, fhx.ErrResumeUnavailable)
	}
	f := fhx.Frame{Version: fhx.Version, Type: fhx.FrameAccept, ExchangeID: id, Checkpoint: r.Upload.Next - 1, ResumeToken: token}
	return s.writeFrame(c, codec, f)
}

func (s *exchangeHTTPState) run(ctx context.Context, id, owner string) error {
	unlock, err := s.lockExchange(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()
	r, err := s.cfg.Store.Get(ctx, id, owner)
	if err != nil {
		return err
	}
	if r.Complete {
		return nil
	}
	if !r.UploadEnded {
		return fhx.ErrMalformed
	}
	chunks, _, err := s.cfg.Store.Read(ctx, id, owner, fhx.Upload, 0, 0)
	if err != nil {
		return err
	}
	readers := make([]io.Reader, 0, len(chunks))
	hasher := sha256.New()
	var total int64
	for _, ch := range chunks {
		total += int64(len(ch.Payload))
		if total > s.cfg.MaxUploadBytes {
			return fhx.ErrTooLarge
		}
		_, _ = hasher.Write(ch.Payload)
		readers = append(readers, bytes.NewReader(ch.Payload))
	}
	if base64.RawURLEncoding.EncodeToString(hasher.Sum(nil)) != r.RequestHash {
		return fhx.ErrConflict
	}
	tmp, err := os.CreateTemp("", "fhx-response-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = tmp.Close(); _ = os.Remove(tmpName) }()
	out := &limitedExchangeFile{file: tmp, limit: s.cfg.MaxDownloadBytes}
	if err = s.handler(ctx, r.Operation, io.MultiReader(readers...), out); err != nil {
		return err
	}
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	seq := r.Download.Next
	buf := make([]byte, s.cfg.ChunkBytes)
	responseChunks := make([][]byte, 0)
	for {
		n, readErr := io.ReadFull(tmp, buf)
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			if n > 0 {
				responseChunks = append(responseChunks, append([]byte(nil), buf[:n]...))
			}
			break
		}
		if readErr != nil {
			return readErr
		}
		responseChunks = append(responseChunks, append([]byte(nil), buf[:n]...))
		seq++
	}
	_, err = s.cfg.Store.CommitDownload(ctx, id, owner, r.Download.Next, responseChunks)
	return err
}

type limitedExchangeFile struct {
	file  *os.File
	limit int64
	count int64
}

func (w *limitedExchangeFile) Write(p []byte) (int, error) {
	if w.count > w.limit || int64(len(p)) > w.limit-w.count {
		return 0, fhx.ErrTooLarge
	}
	n, err := w.file.Write(p)
	w.count += int64(n)
	return n, err
}

func (s *exchangeHTTPState) download(c Ctx) error {
	owner := s.cfg.Owner(c)
	if owner == "" {
		return NewHTTPError(StatusUnauthorized, "FHX_OWNER_REQUIRED", "Authenticated exchange owner is required")
	}
	id := c.Get(fhx.HeaderExchangeID)
	if id == "" {
		id = c.Query("id")
	}
	token := c.Get(fhx.HeaderResumeToken)
	if token == "" {
		token = c.Query("token")
	}
	if id == "" || token == "" {
		return exchangeHTTPError(c, fhx.ErrMalformed)
	}
	r, err := s.cfg.Store.Get(c.Context(), id, owner)
	if err != nil {
		return exchangeHTTPError(c, err)
	}
	if !fhx.EqualToken(r.ResumeTokenHash, fhx.TokenHash(token)) {
		return exchangeHTTPError(c, fhx.ErrOwnerMismatch)
	}
	after := uint64(0)
	v := c.Get(fhx.HeaderAfter)
	if v == "" {
		v = c.Query("after")
	}
	if v != "" {
		after, err = strconv.ParseUint(v, 10, 64)
		if err != nil {
			return exchangeHTTPError(c, fhx.ErrMalformed)
		}
	}
	if r.Download.Next == 0 || after > r.Download.Next-1 {
		return exchangeHTTPError(c, fhx.ErrResumeUnavailable)
	}
	codec := exchangeAcceptCodec(c.Get("Accept"))
	c.Set("Content-Type", fhx.MediaTypeNDJSON)
	if codec == fhx.CodecBinary {
		c.Set("Content-Type", fhx.MediaTypeBinary)
	}
	c.Set("Cache-Control", "no-store")
	return c.Stream(func(w *StreamWriter) error {
		chunks, _, readErr := s.cfg.Store.Read(c.Context(), id, owner, fhx.Download, after, 0)
		if readErr != nil {
			return readErr
		}
		sentCheckpoint := after
		for _, ch := range chunks {
			if ch.Sequence != sentCheckpoint+1 {
				return fhx.ErrSequenceGap
			}
			f := fhx.Frame{Version: fhx.Version, Type: fhx.FrameData, ExchangeID: id, Sequence: ch.Sequence, Payload: ch.Payload}
			if err := fhx.EncodeFrame(w, f, codec, s.cfg.MaxFrameBytes); err != nil {
				return err
			}
			sentCheckpoint = ch.Sequence
		}
		latest, getErr := s.cfg.Store.Get(c.Context(), id, owner)
		if getErr != nil {
			return getErr
		}
		if latest.Complete {
			return fhx.EncodeFrame(w, fhx.Frame{Version: fhx.Version, Type: fhx.FrameEnd, ExchangeID: id, Checkpoint: sentCheckpoint}, codec, s.cfg.MaxFrameBytes)
		}
		return fhx.EncodeFrame(w, fhx.Frame{Version: fhx.Version, Type: fhx.FrameCheckpoint, ExchangeID: id, Checkpoint: sentCheckpoint, ResumeToken: token}, codec, s.cfg.MaxFrameBytes)
	})
}

func (s *exchangeHTTPState) status(c Ctx) error {
	owner := s.cfg.Owner(c)
	id := c.Get(fhx.HeaderExchangeID)
	token := c.Get(fhx.HeaderResumeToken)
	if owner == "" || id == "" || token == "" {
		return exchangeHTTPError(c, fhx.ErrMalformed)
	}
	r, err := s.cfg.Store.Get(c.Context(), id, owner)
	if err != nil {
		return exchangeHTTPError(c, err)
	}
	if r.Upload.Next == 0 {
		return exchangeHTTPError(c, fhx.ErrResumeUnavailable)
	}
	if !fhx.EqualToken(r.ResumeTokenHash, fhx.TokenHash(token)) {
		return exchangeHTTPError(c, fhx.ErrOwnerMismatch)
	}
	c.Set(fhx.HeaderUploadNext, strconv.FormatUint(r.Upload.Next, 10))
	return c.SendStatus(StatusNoContent)
}

func (s *exchangeHTTPState) cancel(c Ctx) error {
	owner := s.cfg.Owner(c)
	id := c.Get(fhx.HeaderExchangeID)
	if id == "" {
		id = c.Query("id")
	}
	token := c.Get(fhx.HeaderResumeToken)
	if token == "" {
		token = c.Query("token")
	}
	if owner == "" || id == "" {
		return exchangeHTTPError(c, fhx.ErrMalformed)
	}
	r, err := s.cfg.Store.Get(c.Context(), id, owner)
	if err != nil {
		return exchangeHTTPError(c, err)
	}
	if !fhx.EqualToken(r.ResumeTokenHash, fhx.TokenHash(token)) {
		return exchangeHTTPError(c, fhx.ErrOwnerMismatch)
	}
	if err = s.cfg.Store.Delete(c.Context(), id, owner); err != nil {
		return exchangeHTTPError(c, err)
	}
	return c.SendStatus(StatusNoContent)
}

func (s *exchangeHTTPState) writeFrame(c Ctx, codec fhx.Codec, f fhx.Frame) error {
	var b bytes.Buffer
	if err := fhx.EncodeFrame(&b, f, codec, s.cfg.MaxFrameBytes); err != nil {
		return err
	}
	c.Set("Content-Type", codec.MediaType())
	return c.SendBytes(b.Bytes())
}

func exchangeHTTPError(c Ctx, err error) error {
	status := StatusBadRequest
	code := "FHX_BAD_REQUEST"
	switch {
	case errors.Is(err, fhx.ErrNotFound):
		status = StatusNotFound
		code = "FHX_NOT_FOUND"
	case errors.Is(err, fhx.ErrExpired), errors.Is(err, fhx.ErrResumeUnavailable):
		status = StatusGone
		code = "FHX_RESUME_UNAVAILABLE"
	case errors.Is(err, fhx.ErrOwnerMismatch):
		status = StatusForbidden
		code = "FHX_FORBIDDEN"
	case errors.Is(err, fhx.ErrConflict), errors.Is(err, fhx.ErrSequenceGap):
		status = StatusConflict
		code = "FHX_CONFLICT"
	case errors.Is(err, fhx.ErrCapacity), errors.Is(err, fhx.ErrTooLarge):
		status = StatusPayloadTooLarge
		code = "FHX_LIMIT"
	case err != nil && !errors.Is(err, fhx.ErrMalformed):
		status = StatusInternalServerError
		code = "FHX_FAILED"
	}
	return NewHTTPError(status, code, fmt.Sprintf("FHX/1 exchange failed: %s", err))
}
