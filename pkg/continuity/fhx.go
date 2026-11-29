package continuity

import (
	"bytes"
	"errors"
	"strings"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/pkg/exchange"
)

// RegisterFHX mounts a framed HTTP adapter. It uses FHX/1 DATA frames with
// canonical continuity envelopes and leaves the existing App.Exchange route
// and its upload/download state machine unchanged.
func (a *Adapter) RegisterFHX(app *fh.App, basePath string) error {
	if err := a.valid(); err != nil {
		return err
	}
	if app == nil || !strings.HasPrefix(basePath, "/") {
		return ErrInvalid
	}
	app.Post(basePath+"/:id/fhx", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		codec := exchange.CodecJSON
		contentType := c.Get("Content-Type")
		if wantsBinary(contentType) {
			codec = exchange.CodecBinary
		}
		body := c.Body()
		if len(body) > exchange.MaxAllowedFrameBytes {
			return c.SendStatus(fh.StatusBadRequest)
		}
		br := bytes.NewReader(body)
		frame, err := exchange.DecodeFrame(br, codec, exchange.DefaultMaxFrameBytes)
		if err == nil && br.Len() != 0 {
			err = ErrInvalid
		}
		if err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if frame.Type != exchange.FrameData || frame.ExchangeID != c.Param("id") || frame.Sequence == 0 {
			return c.SendStatus(fh.StatusBadRequest)
		}
		env, err := Decode(frame.Payload)
		if err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if env.SessionID != "" && env.SessionID != c.Param("id") {
			return c.SendStatus(fh.StatusBadRequest)
		}
		ev, err := a.Store.Append(c.Context(), owner, c.Param("id"), env.EventID, env.Type, env.Payload)
		if err != nil {
			return mapStoreError(c, err)
		}
		c.Set("Content-Type", codec.MediaType())
		var response bytes.Buffer
		if err := exchange.EncodeFrame(&response, exchange.Frame{Version: exchange.Version, Type: exchange.FrameAccept, ExchangeID: c.Param("id"), Checkpoint: ev.Cursor}, codec, exchange.DefaultMaxFrameBytes); err != nil {
			return err
		}
		return c.SendBytes(response.Bytes())
	})
	app.Get(basePath+"/:id/fhx", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		after, err := parseCursor(c.Get(exchange.HeaderAfter), c.Query("after"))
		if err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		codec := exchange.CodecJSON
		if wantsBinary(c.Get("Accept")) {
			codec = exchange.CodecBinary
		}
		c.Set("Content-Type", codec.MediaType())
		streamer, ok := c.(interface {
			Stream(func(*fh.StreamWriter) error) error
		})
		if !ok {
			return errors.New("continuity: FHX streaming requires fh DefaultCtx")
		}
		return streamer.Stream(func(w *fh.StreamWriter) error {
			events, e := a.Store.ReadAfter(c.Context(), owner, c.Param("id"), after, 256)
			if e != nil {
				return e
			}
			last := after
			for _, ev := range events {
				env := Envelope{Version: Version, Type: ev.Type, SessionID: ev.SessionID, EventID: ev.ID, Cursor: ev.Cursor, Payload: ev.Payload}
				payload, encErr := Encode(env)
				if encErr != nil {
					return encErr
				}
				if encErr = exchange.EncodeFrame(w, exchange.Frame{Version: exchange.Version, Type: exchange.FrameData, ExchangeID: ev.SessionID, Sequence: ev.Cursor, Payload: payload}, codec, exchange.DefaultMaxFrameBytes); encErr != nil {
					return encErr
				}
				last = ev.Cursor
			}
			return exchange.EncodeFrame(w, exchange.Frame{Version: exchange.Version, Type: exchange.FrameEnd, ExchangeID: c.Param("id"), Checkpoint: last}, codec, exchange.DefaultMaxFrameBytes)
		})
	})
	return nil
}

func wantsBinary(value string) bool {
	for _, item := range strings.Split(strings.ToLower(value), ",") {
		media := strings.TrimSpace(strings.SplitN(item, ";", 2)[0])
		if media == exchange.MediaTypeBinary {
			return true
		}
	}
	return false
}
