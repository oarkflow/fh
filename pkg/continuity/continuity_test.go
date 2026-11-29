package continuity

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func newTestSession(t *testing.T, store Store) Session {
	t.Helper()
	s, err := NewSession("tenant:user-1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Create(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMemoryStoreIdempotencyCursorAckAndOwnerScope(t *testing.T) {
	store := NewMemoryStore()
	s := newTestSession(t, store)
	ctx := context.Background()
	payload := json.RawMessage(`{"n":1}`)
	one, err := store.Append(ctx, s.Owner, s.ID, "event-0001", "progress", payload)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := store.Append(ctx, s.Owner, s.ID, "event-0001", "progress", payload)
	if err != nil || retry.Cursor != one.Cursor {
		t.Fatalf("idempotent retry = %+v, %v", retry, err)
	}
	if _, err = store.Append(ctx, s.Owner, s.ID, "event-0001", "progress", json.RawMessage(`{"n":2}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting ID error = %v", err)
	}
	two, err := store.Append(ctx, s.Owner, s.ID, "event-0002", "progress", payload)
	if err != nil || two.Cursor != 2 {
		t.Fatalf("second append = %+v, %v", two, err)
	}
	if _, err = store.ReadAfter(ctx, "other-owner", s.ID, 0, 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-owner read error = %v", err)
	}
	if err = store.Acknowledge(ctx, s.Owner, s.ID, "worker", 2); !errors.Is(err, ErrSequence) {
		t.Fatalf("skipped acknowledgment error = %v", err)
	}
	if err = store.Acknowledge(ctx, s.Owner, s.ID, "worker", 1); err != nil {
		t.Fatal(err)
	}
	if err = store.Acknowledge(ctx, s.Owner, s.ID, "worker", 1); err != nil {
		t.Fatalf("ack retry: %v", err)
	}
	if err = store.Acknowledge(ctx, s.Owner, s.ID, "worker", 2); err != nil {
		t.Fatal(err)
	}
	events, err := store.ReadAfter(ctx, s.Owner, s.ID, 1, 10)
	if err != nil || len(events) != 1 || events[0].ID != "event-0002" {
		t.Fatalf("read after cursor = %+v, %v", events, err)
	}
}

func TestEnvelopeRoundTripAndBounds(t *testing.T) {
	want := Envelope{Version: Version, Type: "progress", SessionID: "session_123", EventID: "event-0001", Cursor: 7, Payload: json.RawMessage(`{"percent":50}`)}
	b, err := Encode(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != want.Type || got.Cursor != want.Cursor || got.EventID != want.EventID || string(got.Payload) != string(want.Payload) {
		t.Fatalf("roundtrip = %+v", got)
	}
	if _, err := Decode([]byte(`{"v":1,"type":"ok","extra":true}`)); err == nil {
		t.Fatal("unknown envelope field accepted")
	}
}

func TestExpiredSessionIsUnavailable(t *testing.T) {
	store := NewMemoryStore()
	s, err := NewSession("user", time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Create(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	if _, err = store.Get(context.Background(), s.Owner, s.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired session error = %v", err)
	}
}
