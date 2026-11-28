package exchange

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

type testRoundTripper func(*http.Request) (*http.Response, error)

func (f testRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientUploadRetryAndDownloadCheckpoint(t *testing.T) {
	for _, codec := range []Codec{CodecJSON, CodecBinary} {
		uploads := 0
		client := NewClient("https://example.test/exchange", nil)
		client.Codec = codec
		client.HTTP = &http.Client{Transport: testRoundTripper(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodHead {
				if uploads == 0 {
					return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
				}
				r := &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
				r.Header.Set(HeaderUploadNext, "2")
				return r, nil
			}
			if req.Method == http.MethodPost {
				uploads++
				br := bufio.NewReader(req.Body)
				var open Frame
				for {
					f, err := DecodeFrame(br, codec, DefaultMaxFrameBytes)
					if err == io.EOF {
						break
					}
					if err != nil {
						return nil, err
					}
					if f.Type == FrameOpen {
						open = f
					}
				}
				return response(http.StatusOK, codec, Frame{Version: Version, Type: FrameAccept, ExchangeID: open.ExchangeID, Checkpoint: 1, ResumeToken: open.ResumeToken}), nil
			}
			id := req.Header.Get(HeaderExchangeID)
			return response(http.StatusOK, codec, Frame{Version: Version, Type: FrameData, ExchangeID: id, Sequence: 1, Payload: []byte("result")}, Frame{Version: Version, Type: FrameEnd, ExchangeID: id, Checkpoint: 1}), nil
		})}
		session, err := client.NewSession("echo", []byte("request"))
		if err != nil {
			t.Fatal(err)
		}
		if err = session.Upload(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err = session.Upload(context.Background()); err != nil {
			t.Fatalf("retry upload: %v", err)
		}
		if uploads != 2 {
			t.Fatalf("uploads=%d", uploads)
		}
		var got string
		cursor, err := session.Download(context.Background(), 0, func(_ context.Context, p []byte) error { got = string(p); return nil })
		if err != nil || cursor != 1 || got != "result" {
			t.Fatalf("cursor=%d got=%q err=%v", cursor, got, err)
		}
	}
}

func TestNewSessionFromReaderSpoolsAndCleansUp(t *testing.T) {
	client := NewClient("https://example.test/exchange", nil)
	s, err := client.NewSessionFromReader("upload", strings.NewReader(strings.Repeat("x", 64<<10)), 128<<10)
	if err != nil {
		t.Fatal(err)
	}
	if s.uploadFile == nil || s.uploadSize != 64<<10 || s.RequestHash != Fingerprint([]byte(strings.Repeat("x", 64<<10))) {
		t.Fatalf("unexpected spooled session: size=%d hash=%q", s.uploadSize, s.RequestHash)
	}
	path := s.uploadFile.Name()
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("spool still exists or stat error=%v", err)
	}
}

func TestNewSessionFromReaderEnforcesExactLimit(t *testing.T) {
	client := NewClient("https://example.test/exchange", nil)
	s, err := client.NewSessionFromReader("upload", strings.NewReader("1234"), 4)
	if err != nil {
		t.Fatalf("exact limit rejected: %v", err)
	}
	_ = s.Close()
	if _, err = client.NewSessionFromReader("upload", strings.NewReader("12345"), 4); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("over limit error=%v", err)
	}
}

func TestClientRejectsCheckpointBeyondProcessedData(t *testing.T) {
	client := NewClient("https://example.test/exchange", nil)
	client.HTTP = &http.Client{Transport: testRoundTripper(func(req *http.Request) (*http.Response, error) {
		id := req.Header.Get(HeaderExchangeID)
		return response(http.StatusOK, CodecJSON,
			Frame{Version: Version, Type: FrameData, ExchangeID: id, Sequence: 1, Payload: []byte("one")},
			Frame{Version: Version, Type: FrameEnd, ExchangeID: id, Checkpoint: 2},
		), nil
	})}
	session := &Session{Client: client, ID: "exchange_123", Token: "token"}
	cursor, err := session.Download(context.Background(), 0, func(context.Context, []byte) error { return nil })
	if !errors.Is(err, ErrSequenceGap) || cursor != 1 {
		t.Fatalf("cursor=%d err=%v", cursor, err)
	}
}

func TestClientTreatsTruncatedDownloadAsIncomplete(t *testing.T) {
	client := NewClient("https://example.test/exchange", nil)
	client.HTTP = &http.Client{Transport: testRoundTripper(func(req *http.Request) (*http.Response, error) {
		id := req.Header.Get(HeaderExchangeID)
		return response(http.StatusOK, CodecJSON, Frame{Version: Version, Type: FrameData, ExchangeID: id, Sequence: 1, Payload: []byte("one")}), nil
	})}
	session := &Session{Client: client, ID: "exchange_123", Token: "token"}
	cursor, err := session.Download(context.Background(), 0, func(context.Context, []byte) error { return nil })
	if !errors.Is(err, io.ErrUnexpectedEOF) || cursor != 1 {
		t.Fatalf("cursor=%d err=%v", cursor, err)
	}
}

func response(status int, codec Codec, frames ...Frame) *http.Response {
	body, _ := MarshalFrames(codec, frames...)
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(body)))}
}
