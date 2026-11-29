// Package continuity provides owner-scoped, replayable application sessions
// which can be consumed over more than one transport.
package continuity

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

const Version = 1

var (
	ErrNotFound = errors.New("continuity: session not found")
	ErrConflict = errors.New("continuity: event ID conflicts with stored content")
	ErrInvalid  = errors.New("continuity: invalid request")
	ErrSequence = errors.New("continuity: acknowledgment must advance by one")
)

// Envelope is the common application message carried by FHX/HTTP, SSE,
// WebSocket, and MIRA. Payload remains opaque to the transport layer.
type Envelope struct {
	Version   int             `json:"v"`
	Type      string          `json:"type"`
	EventType string          `json:"event_type,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	EventID   string          `json:"event_id,omitempty"`
	Cursor    uint64          `json:"cursor,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Error     string          `json:"error,omitempty"`
	Consumer  string          `json:"consumer,omitempty"`
}

func (e Envelope) Validate() error {
	if e.Version != Version || len(e.Type) == 0 || len(e.Type) > 64 || len(e.EventType) > 64 || len(e.SessionID) > 128 || len(e.EventID) > 256 || len(e.Payload) > 1<<20 {
		return ErrInvalid
	}
	return nil
}

func Encode(e Envelope) ([]byte, error) {
	if e.Version == 0 {
		e.Version = Version
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

func Decode(b []byte) (Envelope, error) {
	var e Envelope
	if len(b) == 0 || len(b) > 2<<20 {
		return e, ErrInvalid
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return e, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return e, ErrInvalid
	}
	if err := e.Validate(); err != nil {
		return e, err
	}
	return e, nil
}

type Session struct {
	ID        string    `json:"id"`
	Owner     string    `json:"-"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

type Event struct {
	SessionID string          `json:"session_id"`
	ID        string          `json:"event_id"`
	Cursor    uint64          `json:"cursor"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// Store is shared by all transport adapters. Acknowledge advances a consumer
// checkpoint one event at a time and never beyond the last stored event.
type Store interface {
	Create(context.Context, Session) error
	Get(context.Context, string, string) (Session, error)
	Append(context.Context, string, string, string, string, json.RawMessage) (Event, error)
	ReadAfter(context.Context, string, string, uint64, int) ([]Event, error)
	Acknowledge(context.Context, string, string, string, uint64) error
}

func NewSession(owner string, ttl time.Duration) (Session, error) {
	if owner == "" || len(owner) > 512 {
		return Session{}, ErrInvalid
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if ttl > 30*24*time.Hour {
		return Session{}, ErrInvalid
	}
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return Session{}, err
	}
	now := time.Now().UTC()
	return Session{ID: base64.RawURLEncoding.EncodeToString(b), Owner: owner, CreatedAt: now, ExpiresAt: now.Add(ttl)}, nil
}
