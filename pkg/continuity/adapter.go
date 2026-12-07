package continuity

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/pkg/websocket"
	"github.com/oarkflow/fh/protocol"
)

type OwnerFunc func(fh.Ctx) string

type Adapter struct {
	Store        Store
	Owner        OwnerFunc
	SessionTTL   time.Duration
	PollInterval time.Duration
}

type createRequest struct {
	TTLMillis int64 `json:"ttl_ms,omitempty"`
}

const maxSessionTTL = 30 * 24 * time.Hour

func (a *Adapter) valid() error {
	if a == nil || a.Store == nil || a.Owner == nil {
		return errors.New("continuity: store and owner resolver are required")
	}
	return nil
}

// RegisterHTTP mounts JSON session creation/publication/acknowledgment,
// cursor-resumable SSE, and bidirectional WebSocket endpoints.
func (a *Adapter) RegisterHTTP(app *fh.App, basePath string) error {
	if err := a.valid(); err != nil {
		return err
	}
	if app == nil || !strings.HasPrefix(basePath, "/") {
		return ErrInvalid
	}
	if a.PollInterval <= 0 {
		a.PollInterval = 250 * time.Millisecond
	}
	app.Post(basePath, func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		var req createRequest
		if len(c.Body()) > 0 {
			if err := c.BindJSON(&req); err != nil {
				return c.SendStatus(fh.StatusBadRequest)
			}
		}
		ttl := a.SessionTTL
		if req.TTLMillis > int64(maxSessionTTL/time.Millisecond) {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if req.TTLMillis > 0 {
			ttl = time.Duration(req.TTLMillis) * time.Millisecond
		}
		session, err := NewSession(owner, ttl)
		if err != nil {
			return err
		}
		if err = a.Store.Create(c.Context(), session); err != nil {
			return mapStoreError(c, err)
		}
		return c.Status(fh.StatusCreated).JSON(session)
	})
	app.Get(basePath+"/:id", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		session, err := a.Store.Get(c.Context(), owner, c.Param("id"))
		if err != nil {
			return mapStoreError(c, err)
		}
		return c.JSON(session)
	})
	app.Post(basePath+"/:id/events", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		var req Envelope
		if err := c.BindJSON(&req); err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if err := req.Validate(); err != nil || req.SessionID != "" && req.SessionID != c.Param("id") {
			return c.SendStatus(fh.StatusBadRequest)
		}
		ev, err := a.Store.Append(c.Context(), owner, c.Param("id"), req.EventID, req.Type, req.Payload)
		if err != nil {
			return mapStoreError(c, err)
		}
		return c.Status(fh.StatusCreated).JSON(ev)
	})
	app.Post(basePath+"/:id/ack", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		var req struct {
			Consumer string `json:"consumer"`
			Cursor   uint64 `json:"cursor"`
		}
		if err := c.BindJSON(&req); err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if err := a.Store.Acknowledge(c.Context(), owner, c.Param("id"), req.Consumer, req.Cursor); err != nil {
			return mapStoreError(c, err)
		}
		return c.SendStatus(fh.StatusNoContent)
	})
	app.Get(basePath+"/:id/events", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		after, err := parseCursor(c.Get("Last-Event-ID"), c.Query("after"))
		if err != nil {
			return c.SendStatus(fh.StatusBadRequest)
		}
		if _, err = a.Store.Get(c.Context(), owner, c.Param("id")); err != nil {
			return mapStoreError(c, err)
		}
		streamer, ok := c.(interface {
			SSE(func(*fh.SSE) error) error
		})
		if !ok {
			return errors.New("continuity: SSE requires fh DefaultCtx")
		}
		return streamer.SSE(func(sse *fh.SSE) error {
			cursor := after
			ticker := time.NewTicker(a.PollInterval)
			defer ticker.Stop()
			for {
				events, readErr := a.Store.ReadAfter(sse.Context(), owner, c.Param("id"), cursor, 64)
				if readErr != nil {
					return readErr
				}
				for _, ev := range events {
					env := Envelope{Version: Version, Type: ev.Type, SessionID: ev.SessionID, EventID: ev.ID, Cursor: ev.Cursor, Payload: ev.Payload}
					if err := sse.WriteEvent(fh.SSEEvent{ID: strconv.FormatUint(ev.Cursor, 10), Event: ev.Type, Data: env}); err != nil {
						return err
					}
					cursor = ev.Cursor
				}
				if len(events) == 64 {
					continue
				}
				select {
				case <-sse.Done():
					return nil
				case <-sse.Context().Done():
					return nil
				case <-ticker.C:
					if len(events) == 0 {
						if err := sse.Ping(); err != nil {
							return err
						}
					}
				}
			}
		})
	})
	wsCfg := websocket.DefaultConfig()
	wsCfg.Subprotocols = []string{"fh-continuity.v1"}
	// Browser WebSocket handshakes include Origin. Permit this adapter's
	// same-origin UI while retaining the WebSocket package's secure default
	// against cross-origin browser connections.
	wsCfg.CheckOrigin = continuityWebSocketOrigin
	app.Get(basePath+"/:id/ws", func(c fh.Ctx) error {
		owner := a.Owner(c)
		if owner == "" {
			return c.SendStatus(fh.StatusUnauthorized)
		}
		id, ctx := c.Param("id"), c.Context()
		if _, err := a.Store.Get(ctx, owner, id); err != nil {
			return mapStoreError(c, err)
		}
		handler := websocket.NewWithConfig(wsCfg, func(conn *websocket.Conn) error { return a.serveWebSocket(ctx, owner, id, conn) })
		return handler(c)
	})
	return nil
}

func continuityWebSocketOrigin(c fh.Ctx) bool {
	origin := strings.TrimSpace(c.Get("Origin"))
	if origin == "" {
		// Native clients commonly omit Origin; authentication and session
		// ownership are still enforced by the route.
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return false
	}
	requestHost := strings.TrimSpace(c.Get("Host"))
	if requestHost == "" || !strings.EqualFold(u.Host, requestHost) {
		return false
	}
	wantScheme := "http"
	if _, ok := fh.RequestTLSState(c); ok {
		wantScheme = "https"
	}
	return strings.EqualFold(u.Scheme, wantScheme)
}

func parseCursor(header, query string) (uint64, error) {
	v := strings.TrimSpace(header)
	if v == "" {
		v = query
	}
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, ErrInvalid
	}
	return n, nil
}

func mapStoreError(c fh.Ctx, err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return c.SendStatus(fh.StatusNotFound)
	case errors.Is(err, ErrConflict), errors.Is(err, ErrSequence), errors.Is(err, ErrInvalid):
		return c.Status(fh.StatusConflict).JSON(map[string]string{"error": err.Error()})
	default:
		return c.Status(fh.StatusServiceUnavailable).JSON(map[string]string{"error": "continuity store unavailable"})
	}
}

func (a *Adapter) serveWebSocket(ctx context.Context, owner, id string, conn *websocket.Conn) error {
	type incoming struct {
		env Envelope
		err error
	}
	in := make(chan incoming, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, b, err := conn.ReadMessage()
			if err != nil {
				return
			}
			env, err := Decode(b)
			select {
			case in <- incoming{env, err}:
			case <-ctx.Done():
				return
			}
		}
	}()
	cursor := uint64(0)
	ticker := time.NewTicker(a.PollInterval)
	defer ticker.Stop()
	send := func(env Envelope) error {
		b, err := Encode(env)
		if err != nil {
			return err
		}
		return conn.WriteMessage(websocket.Text, b)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-done:
			return nil
		case msg := <-in:
			if msg.err != nil {
				if err := send(Envelope{Version: Version, Type: "error", Error: "invalid envelope"}); err != nil {
					return err
				}
				continue
			}
			env := msg.env
			if env.SessionID != "" && env.SessionID != id {
				if err := send(Envelope{Version: Version, Type: "error", Error: "session mismatch"}); err != nil {
					return err
				}
				continue
			}
			switch env.Type {
			case "publish":
				eventType := env.EventType
				if eventType == "" {
					eventType = "message"
				}
				ev, err := a.Store.Append(ctx, owner, id, env.EventID, eventType, env.Payload)
				if err != nil {
					if e := send(Envelope{Version: Version, Type: "error", Error: "publish failed"}); e != nil {
						return e
					}
					continue
				}
				if err = send(Envelope{Version: Version, Type: "stored", SessionID: id, EventID: ev.ID, Cursor: ev.Cursor}); err != nil {
					return err
				}
			case "ack":
				if err := a.Store.Acknowledge(ctx, owner, id, env.Consumer, env.Cursor); err != nil {
					if e := send(Envelope{Version: Version, Type: "error", Error: "ack rejected"}); e != nil {
						return e
					}
				} else if err = send(Envelope{Version: Version, Type: "acked", SessionID: id, Cursor: env.Cursor}); err != nil {
					return err
				}
			case "replay":
				cursor = env.Cursor
			default:
				if err := send(Envelope{Version: Version, Type: "error", Error: "unknown operation"}); err != nil {
					return err
				}
			}
		case <-ticker.C:
			events, err := a.Store.ReadAfter(ctx, owner, id, cursor, 64)
			if err != nil {
				return err
			}
			for _, ev := range events {
				if err = send(Envelope{Version: Version, Type: ev.Type, SessionID: id, EventID: ev.ID, Cursor: ev.Cursor, Payload: ev.Payload}); err != nil {
					return err
				}
				cursor = ev.Cursor
			}
		}
	}
}

// HandleMIRA serves a reliable MIRA channel using the common envelope. The
// authenticated certificate identity is the owner; it is never client data.
func (a *Adapter) HandleMIRA(ctx context.Context, identity string, ch protocol.Channel) error {
	if a == nil || a.Store == nil {
		return errors.New("continuity: store is required")
	}
	if identity == "" || ch == nil {
		return ErrInvalid
	}
	if a.PollInterval <= 0 {
		a.PollInterval = 250 * time.Millisecond
	}
	type incoming struct {
		msg protocol.Message
		err error
	}
	messages := make(chan incoming, 1)
	go func() {
		for {
			msg, err := ch.Receive(ctx)
			select {
			case messages <- incoming{msg, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	ticker := time.NewTicker(a.PollInterval)
	defer ticker.Stop()
	subscriptions := map[string]uint64{}
	write := func(env Envelope) error {
		b, err := Encode(env)
		if err != nil {
			return err
		}
		_, err = ch.Send(ctx, b)
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case in := <-messages:
			if in.err != nil {
				return in.err
			}
			env, err := Decode(in.msg.Payload)
			if err != nil {
				if e := write(Envelope{Version: Version, Type: "error", Error: "invalid envelope"}); e != nil {
					return e
				}
				continue
			}
			switch env.Type {
			case "publish":
				eventType := env.EventType
				if eventType == "" {
					eventType = "message"
				}
				ev, e := a.Store.Append(ctx, identity, env.SessionID, env.EventID, eventType, env.Payload)
				if e != nil {
					if x := write(Envelope{Version: Version, Type: "error", Error: "publish failed"}); x != nil {
						return x
					}
					continue
				}
				if e = ch.Acknowledge(ctx, in.msg.MessageID, protocol.AckStored); e != nil {
					return e
				}
				if e = write(Envelope{Version: Version, Type: "stored", SessionID: env.SessionID, EventID: ev.ID, Cursor: ev.Cursor}); e != nil {
					return e
				}
			case "subscribe", "replay":
				if _, e := a.Store.Get(ctx, identity, env.SessionID); e != nil {
					if x := write(Envelope{Version: Version, Type: "error", Error: "session unavailable"}); x != nil {
						return x
					}
					continue
				}
				subscriptions[env.SessionID] = env.Cursor
			case "ack":
				if e := a.Store.Acknowledge(ctx, identity, env.SessionID, env.Consumer, env.Cursor); e != nil {
					if x := write(Envelope{Version: Version, Type: "error", Error: "ack rejected"}); x != nil {
						return x
					}
				} else if e = write(Envelope{Version: Version, Type: "acked", SessionID: env.SessionID, Cursor: env.Cursor}); e != nil {
					return e
				}
			default:
				if e := write(Envelope{Version: Version, Type: "error", Error: "unknown operation"}); e != nil {
					return e
				}
			}
		case <-ticker.C:
			for id, cursor := range subscriptions {
				events, err := a.Store.ReadAfter(ctx, identity, id, cursor, 64)
				if err != nil {
					delete(subscriptions, id)
					continue
				}
				for _, ev := range events {
					if err = write(Envelope{Version: Version, Type: ev.Type, SessionID: id, EventID: ev.ID, Cursor: ev.Cursor, Payload: ev.Payload}); err != nil {
						return err
					}
					subscriptions[id] = ev.Cursor
				}
			}
		}
	}
}
