package continuity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"
)

// MemoryStore is a bounded-use development and test store. It is process-local
// and does not survive restarts; production replicas should use PostgresStore.
type MemoryStore struct {
	mu       sync.Mutex
	sessions map[string]Session
	events   map[string][]Event
	byID     map[string]map[string]Event
	acks     map[string]uint64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{sessions: map[string]Session{}, events: map[string][]Event{}, byID: map[string]map[string]Event{}, acks: map[string]uint64{}}
}
func sk(owner, id string) string { return owner + "\x00" + id }
func (s *MemoryStore) Create(_ context.Context, v Session) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := sk(v.Owner, v.ID)
	if v.Owner == "" || v.ID == "" || !v.ExpiresAt.After(v.CreatedAt) {
		return ErrInvalid
	}
	if _, ok := s.sessions[k]; ok {
		return ErrConflict
	}
	s.sessions[k] = v
	s.byID[k] = map[string]Event{}
	return nil
}
func (s *MemoryStore) Get(_ context.Context, owner, id string) (Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.sessions[sk(owner, id)]
	if !ok || !time.Now().Before(v.ExpiresAt) {
		return Session{}, ErrNotFound
	}
	return v, nil
}
func (s *MemoryStore) Append(_ context.Context, owner, id, eventID, eventType string, p json.RawMessage) (Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := sk(owner, id)
	v, ok := s.sessions[k]
	if !ok || !time.Now().Before(v.ExpiresAt) {
		return Event{}, ErrNotFound
	}
	if eventID == "" || len(eventID) > 256 || eventType == "" || len(eventType) > 64 || len(p) > 1<<20 || len(p) > 0 && !json.Valid(p) {
		return Event{}, ErrInvalid
	}
	h := sha256.Sum256(p)
	hash := hex.EncodeToString(h[:])
	if old, ok := s.byID[k][eventID]; ok {
		oh := sha256.Sum256(old.Payload)
		if old.Type != eventType || hex.EncodeToString(oh[:]) != hash {
			return Event{}, ErrConflict
		}
		return old, nil
	}
	ev := Event{SessionID: id, ID: eventID, Cursor: uint64(len(s.events[k]) + 1), Type: eventType, Payload: append(json.RawMessage(nil), p...), CreatedAt: time.Now().UTC()}
	s.events[k] = append(s.events[k], ev)
	s.byID[k][eventID] = ev
	return ev, nil
}
func (s *MemoryStore) ReadAfter(_ context.Context, owner, id string, after uint64, limit int) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := sk(owner, id)
	v, ok := s.sessions[k]
	if !ok || !time.Now().Before(v.ExpiresAt) {
		return nil, ErrNotFound
	}
	if limit <= 0 || limit > 256 {
		limit = 64
	}
	all := s.events[k]
	out := make([]Event, 0, min(limit, len(all)))
	for _, e := range all {
		if e.Cursor > after {
			e.Payload = append(json.RawMessage(nil), e.Payload...)
			out = append(out, e)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}
func (s *MemoryStore) Acknowledge(_ context.Context, owner, id, consumer string, cursor uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := sk(owner, id)
	v, ok := s.sessions[k]
	if !ok || !time.Now().Before(v.ExpiresAt) {
		return ErrNotFound
	}
	if consumer == "" || len(consumer) > 256 {
		return ErrInvalid
	}
	ak := k + "\x00" + consumer
	cur := s.acks[ak]
	if cursor == cur {
		return nil
	}
	if cursor != cur+1 || cursor > uint64(len(s.events[k])) {
		return ErrSequence
	}
	s.acks[ak] = cursor
	return nil
}
