package continuity_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/oarkflow/fh"
	"github.com/oarkflow/fh/pkg/continuity"
	"github.com/oarkflow/fh/pkg/exchange"
	"github.com/oarkflow/fh/protocol"
)

func request(t *testing.T, store *continuity.MemoryStore, method, path, contentType string, body io.Reader, headers map[string]string) *http.Response {
	t.Helper()
	app := fh.New()
	a := &continuity.Adapter{Store: store, Owner: func(fh.Ctx) string { return "test-owner" }, PollInterval: 10 * time.Millisecond}
	if err := a.RegisterHTTP(app, "/sessions"); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterFHX(app, "/sessions"); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(method, "http://localhost"+path, body)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, 2000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Shutdown() })
	return resp
}

type fakeChannel struct {
	incoming chan protocol.Message
	outgoing chan []byte
	acked    chan protocol.ReceiptLevel
	next     uint64
}

func newFakeChannel() *fakeChannel {
	return &fakeChannel{incoming: make(chan protocol.Message, 8), outgoing: make(chan []byte, 8), acked: make(chan protocol.ReceiptLevel, 8)}
}
func (c *fakeChannel) ID() uint64 { return 1 }
func (c *fakeChannel) Send(_ context.Context, p []byte) (uint64, error) {
	c.next++
	c.outgoing <- append([]byte(nil), p...)
	return c.next, nil
}
func (c *fakeChannel) Receive(ctx context.Context) (protocol.Message, error) {
	select {
	case m := <-c.incoming:
		return m, nil
	case <-ctx.Done():
		return protocol.Message{}, ctx.Err()
	}
}
func (c *fakeChannel) AwaitReceipt(context.Context, uint64, protocol.ReceiptLevel) (protocol.Receipt, error) {
	return protocol.Receipt{}, nil
}
func (c *fakeChannel) Acknowledge(_ context.Context, _ uint64, l protocol.ReceiptLevel) error {
	c.acked <- l
	return nil
}
func (c *fakeChannel) Close(context.Context) error { return nil }

func TestMIRAUsesSharedStoreAndStoredAck(t *testing.T) {
	store := continuity.NewMemoryStore()
	session, err := continuity.NewSession("device-7", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Create(context.Background(), session); err != nil {
		t.Fatal(err)
	}
	a := &continuity.Adapter{Store: store, PollInterval: 5 * time.Millisecond}
	ch := newFakeChannel()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.HandleMIRA(ctx, "device-7", ch) }()
	request, err := continuity.Encode(continuity.Envelope{Version: continuity.Version, Type: "publish", EventType: "reading", SessionID: session.ID, EventID: "reading-0001", Payload: json.RawMessage(`{"temp":21}`)})
	if err != nil {
		t.Fatal(err)
	}
	ch.incoming <- protocol.Message{MessageID: 1, Payload: request}
	select {
	case raw := <-ch.outgoing:
		var response continuity.Envelope
		if err = json.Unmarshal(raw, &response); err != nil {
			t.Fatal(err)
		}
		if response.Type != "stored" || response.Cursor != 1 {
			t.Fatalf("stored response=%+v", response)
		}
	case <-time.After(time.Second):
		select {
		case handlerErr := <-done:
			t.Fatalf("MIRA handler exited before publish response: %v", handlerErr)
		default:
			t.Fatal("MIRA publish did not receive stored response")
		}
	}
	select {
	case ack := <-ch.acked:
		if ack != protocol.AckStored {
			t.Fatalf("MIRA ack level=%v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("MIRA publish was not acknowledged after store commit")
	}
	request, err = continuity.Encode(continuity.Envelope{Version: continuity.Version, Type: "subscribe", SessionID: session.ID, Cursor: 0})
	if err != nil {
		t.Fatal(err)
	}
	ch.incoming <- protocol.Message{MessageID: 2, Payload: request}
	select {
	case raw := <-ch.outgoing:
		var event continuity.Envelope
		if err = json.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
		if event.Type != "reading" || event.EventID != "reading-0001" || event.Cursor != 1 {
			t.Fatalf("MIRA replay=%+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("MIRA replay did not return the stored event")
	}
	cancel()
	select {
	case err = <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("MIRA handler exit=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("MIRA handler did not stop")
	}
}

func TestHTTPCreatePublishAndFHXReplay(t *testing.T) {
	store := continuity.NewMemoryStore()
	resp := request(t, store, http.MethodPost, "/sessions", "application/json", strings.NewReader("{}"), nil)
	var session continuity.Session
	if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || session.ID == "" {
		t.Fatalf("create status=%d session=%+v", resp.StatusCode, session)
	}
	resp = request(t, store, http.MethodPost, "/sessions/"+session.ID+"/events", "application/json", strings.NewReader(`{"v":1,"type":"progress","event_id":"http-0001","payload":{"p":25}}`), nil)
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("publish status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	encoded, err := continuity.Encode(continuity.Envelope{Version: continuity.Version, Type: "progress", SessionID: session.ID, EventID: "fhx-0002", Payload: json.RawMessage(`{"p":50}`)})
	if err != nil {
		t.Fatal(err)
	}
	var reqFrame bytes.Buffer
	if err = exchange.EncodeFrame(&reqFrame, exchange.Frame{Version: exchange.Version, Type: exchange.FrameData, ExchangeID: session.ID, Sequence: 1, Payload: encoded}, exchange.CodecJSON, exchange.DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
	if _, err = exchange.DecodeFrame(bytes.NewReader(reqFrame.Bytes()), exchange.CodecJSON, exchange.DefaultMaxFrameBytes); err != nil {
		t.Fatalf("local frame decode: %v; body=%q", err, reqFrame.Bytes())
	}
	r := request(t, store, http.MethodPost, "/sessions/"+session.ID+"/fhx", exchange.MediaTypeJSON, &reqFrame, nil)
	if r.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(r.Body)
		r.Body.Close()
		t.Fatalf("FHX publish status=%d body=%q", r.StatusCode, body)
	}
	accepted, err := exchange.DecodeFrame(bufio.NewReader(r.Body), exchange.CodecJSON, exchange.DefaultMaxFrameBytes)
	r.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != http.StatusOK || accepted.Type != exchange.FrameAccept || accepted.Checkpoint != 2 {
		t.Fatalf("FHX response status=%d frame=%+v", r.StatusCode, accepted)
	}
	r = request(t, store, http.MethodGet, "/sessions/"+session.ID+"/fhx?after=1", "", nil, map[string]string{"Accept": exchange.MediaTypeNDJSON})
	frames := bufio.NewReader(r.Body)
	data, err := exchange.DecodeFrame(frames, exchange.CodecJSON, exchange.DefaultMaxFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	end, err := exchange.DecodeFrame(frames, exchange.CodecJSON, exchange.DefaultMaxFrameBytes)
	r.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	var env continuity.Envelope
	if err = json.Unmarshal(data.Payload, &env); err != nil {
		t.Fatal(err)
	}
	if data.Type != exchange.FrameData || env.EventID != "fhx-0002" || end.Type != exchange.FrameEnd || end.Checkpoint != 2 {
		t.Fatalf("FHX replay data=%+v envelope=%+v end=%+v", data, env, end)
	}
}

func TestHTTPAckCannotSkip(t *testing.T) {
	store := continuity.NewMemoryStore()
	s, err := continuity.NewSession("test-owner", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	_, err = store.Append(t.Context(), s.Owner, s.ID, "event-0001", "progress", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	r := request(t, store, http.MethodPost, "/sessions/"+s.ID+"/ack", "application/json", strings.NewReader(`{"consumer":"worker","cursor":2}`), nil)
	defer r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		b, _ := io.ReadAll(r.Body)
		t.Fatalf("skip ack status=%d body=%s", r.StatusCode, b)
	}
}

func TestHTTPValidatesSessionBeforeStreaming(t *testing.T) {
	store := continuity.NewMemoryStore()
	session, err := continuity.NewSession("test-owner", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Create(context.Background(), session); err != nil {
		t.Fatal(err)
	}

	resp := request(t, store, http.MethodGet, "/sessions/"+session.ID, "", nil, nil)
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("existing session status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	resp = request(t, store, http.MethodGet, "/sessions/test/events?after=0", "", nil, nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("missing session SSE status=%d body=%s", resp.StatusCode, b)
	}
}
