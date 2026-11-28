package exchange

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCodecRoundTripConformance(t *testing.T) {
	want := Frame{Version: Version, Type: FrameData, ExchangeID: "exchange_123", Operation: "echo", RequestHash: Fingerprint([]byte("body")), Sequence: 7, Payload: []byte{0, 1, 2, 255}}
	for _, codec := range []Codec{CodecJSON, CodecBinary} {
		t.Run(map[Codec]string{CodecJSON: "json", CodecBinary: "binary"}[codec], func(t *testing.T) {
			b, err := MarshalFrames(codec, want)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeFrame(bytes.NewReader(b), codec, DefaultMaxFrameBytes)
			if err != nil {
				t.Fatal(err)
			}
			if got.ExchangeID != want.ExchangeID || got.Type != want.Type || got.Sequence != want.Sequence || !bytes.Equal(got.Payload, want.Payload) {
				t.Fatalf("round trip mismatch: %+v", got)
			}
		})
	}
}

func TestVersionedWireFixtures(t *testing.T) {
	want := Frame{Version: Version, Type: FrameData, ExchangeID: "fhx_demo_01", Sequence: 1, Payload: []byte("ok")}
	jsonFixture, err := os.ReadFile(filepath.Join("testdata", "data.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	jsonWire, err := MarshalFrames(CodecJSON, want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(jsonFixture, jsonWire) {
		t.Fatalf("JSON fixture mismatch: %s", jsonWire)
	}
	hexFixture, err := os.ReadFile(filepath.Join("testdata", "data.hex"))
	if err != nil {
		t.Fatal(err)
	}
	binaryWire, err := MarshalFrames(CodecBinary, want)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(hexFixture)) != hex.EncodeToString(binaryWire) {
		t.Fatalf("binary fixture mismatch: %x", binaryWire)
	}
}

func TestCodecConsecutiveFrames(t *testing.T) {
	frames := []Frame{{Version: Version, Type: FrameOpen, ExchangeID: "test_exchange_123", Operation: "echo", RequestHash: Fingerprint([]byte("hello world")), ResumeToken: "opaque-resume-token"}, {Version: Version, Type: FrameData, ExchangeID: "test_exchange_123", Sequence: 1, Payload: []byte("hello world")}, {Version: Version, Type: FrameEnd, ExchangeID: "test_exchange_123"}}
	for _, codec := range []Codec{CodecJSON, CodecBinary} {
		b, err := MarshalFrames(codec, frames...)
		if err != nil {
			t.Fatal(err)
		}
		r := bufio.NewReader(bytes.NewReader(b))
		for i := range frames {
			got, err := DecodeFrame(r, codec, DefaultMaxFrameBytes)
			if err != nil || got.Type != frames[i].Type {
				t.Fatalf("codec %v frame %d got=%+v err=%v", codec, i, got, err)
			}
		}
		if _, err = DecodeFrame(r, codec, DefaultMaxFrameBytes); !errors.Is(err, io.EOF) {
			t.Fatalf("codec %v trailing error=%v", codec, err)
		}
	}
}

func TestCheckpointEmptyAndCommittedStates(t *testing.T) {
	if (Checkpoint{Next: 1}).HasCommitted() || (Checkpoint{Next: 1}).LastCommitted() != 0 {
		t.Fatal("initial checkpoint must represent no committed chunks")
	}
	if !(Checkpoint{Next: 2}).HasCommitted() || (Checkpoint{Next: 2}).LastCommitted() != 1 {
		t.Fatal("checkpoint after one chunk must report sequence 1")
	}
}

func TestCodecRejectsMalformedAndOversized(t *testing.T) {
	if _, err := DecodeFrame(bytes.NewBufferString(`{"v":9,"type":3}`+"\n"), CodecJSON, 1024); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("version error=%v", err)
	}
	if _, err := DecodeFrame(bytes.NewBufferString("{\"v\":1,\"type\":3,\"unknown\":true}\n"), CodecJSON, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("unknown-field error=%v", err)
	}
	if _, err := DecodeFrame(bytes.NewBufferString("123456789\n"), CodecJSON, 4); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("limit error=%v", err)
	}
	if _, err := DecodeFrame(bytes.NewBufferString(strings.Repeat("x", 1<<20)), CodecJSON, 32); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("unterminated line limit error=%v", err)
	}
	if _, err := DecodeFrame(bytes.NewBufferString("{ \"v\":1,\"type\":3,\"id\":\"fhx_demo_01\",\"seq\":1,\"payload\":\"b2s=\" }\n"), CodecJSON, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("noncanonical error=%v", err)
	}
	if _, err := DecodeFrame(bytes.NewReader([]byte("FHX1")), CodecBinary, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("truncated error=%v", err)
	}
}

func TestEncodeFrameHandlesShortWritesAndBoundsErrors(t *testing.T) {
	f := Frame{Version: Version, Type: FrameError, ErrorCode: "X", Error: "message"}
	if err := EncodeFrame(shortWriter{}, f, CodecBinary, DefaultMaxFrameBytes); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write error=%v", err)
	}
	f.Error = strings.Repeat("x", 4097)
	if err := EncodeFrame(io.Discard, f, CodecJSON, DefaultMaxFrameBytes); !errors.Is(err, ErrMalformed) {
		t.Fatalf("oversized error field=%v", err)
	}
	if err := EncodeFrame(io.Discard, Frame{Version: Version, Type: FrameEnd}, CodecJSON, len(`{"v":1,"type":5}`)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("JSON newline not counted in frame limit: %v", err)
	}
}

type shortWriter struct{}

func (shortWriter) Write([]byte) (int, error) { return 0, nil }

func TestMemoryStoreSequenceReplayAndOwner(t *testing.T) {
	s := NewMemoryStore(StoreLimits{})
	defer s.Close()
	now := time.Now().UTC()
	r := Record{ID: "exchange_123", Owner: "alice", Operation: "echo", RequestHash: Fingerprint([]byte("x")), CreatedAt: now, ExpiresAt: now.Add(time.Hour), Upload: Checkpoint{Next: 1}, Download: Checkpoint{Next: 1}}
	if err := s.Create(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	cp, err := s.Append(context.Background(), r.ID, r.Owner, Upload, 1, []byte("a"))
	if err != nil || cp.Next != 2 {
		t.Fatalf("append checkpoint=%+v err=%v", cp, err)
	}
	if _, err = s.Append(context.Background(), r.ID, r.Owner, Upload, 1, []byte("a")); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if _, err = s.Append(context.Background(), r.ID, r.Owner, Upload, 1, []byte("b")); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting replay=%v", err)
	}
	if _, err = s.Append(context.Background(), r.ID, r.Owner, Upload, 3, []byte("gap")); !errors.Is(err, ErrSequenceGap) {
		t.Fatalf("gap=%v", err)
	}
	if _, err = s.Get(context.Background(), r.ID, "bob"); !errors.Is(err, ErrOwnerMismatch) {
		t.Fatalf("owner=%v", err)
	}
}

func TestMemoryStoreBoundsEmptyChunkMetadata(t *testing.T) {
	s := NewMemoryStore(StoreLimits{MaxChunks: 1})
	defer s.Close()
	now := time.Now().UTC()
	r := Record{ID: "exchange_empty_01", Owner: "alice", Operation: "echo", RequestHash: Fingerprint(nil), CreatedAt: now, ExpiresAt: now.Add(time.Hour), Upload: Checkpoint{Next: 1}, Download: Checkpoint{Next: 1}}
	if err := s.Create(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(context.Background(), r.ID, r.Owner, Upload, 1, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(context.Background(), r.ID, r.Owner, Upload, 2, nil); !errors.Is(err, ErrCapacity) {
		t.Fatalf("second empty chunk error=%v", err)
	}
}

func TestCommitDownloadPersistsTerminalResultAtomically(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	r := Record{ID: "exchange_commit_01", Owner: "alice", Operation: "echo", RequestHash: Fingerprint(nil), CreatedAt: now, ExpiresAt: now.Add(time.Hour), Upload: Checkpoint{Next: 1}, Download: Checkpoint{Next: 1}}
	stores := []struct {
		name string
		new  func(*testing.T) Store
	}{
		{name: "memory", new: func(*testing.T) Store { return NewMemoryStore(StoreLimits{}) }},
		{name: "file", new: func(t *testing.T) Store {
			s, err := OpenFileStore(t.TempDir(), StoreLimits{})
			if err != nil {
				t.Fatal(err)
			}
			return s
		}},
	}
	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.new(t)
			defer s.Close()
			if err := s.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
			if err := s.EndUpload(ctx, r.ID, r.Owner); err != nil {
				t.Fatal(err)
			}
			cp, err := s.CommitDownload(ctx, r.ID, r.Owner, 1, [][]byte{[]byte("result")})
			if err != nil || cp.Next != 2 {
				t.Fatalf("commit cp=%+v err=%v", cp, err)
			}
			if _, err = s.CommitDownload(ctx, r.ID, r.Owner, 1, [][]byte{[]byte("result")}); err != nil {
				t.Fatalf("replayed commit=%v", err)
			}
			got, err := s.Get(ctx, r.ID, r.Owner)
			if err != nil || !got.Complete || got.Download.Next != 2 {
				t.Fatalf("record=%+v err=%v", got, err)
			}
		})
	}
}

func TestFileStoreRecoversAndQuarantines(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStore(dir, StoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	r := Record{ID: "exchange_123", Owner: "alice", Operation: "echo", RequestHash: Fingerprint(nil), CreatedAt: now, ExpiresAt: now.Add(time.Hour), Upload: Checkpoint{Next: 1}, Download: Checkpoint{Next: 1}}
	if err = s.Create(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Append(context.Background(), r.ID, r.Owner, Upload, 1, []byte("persisted")); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "broken.fhx"), []byte("not json"), 0600); err != nil {
		t.Fatal(err)
	}
	s, err = OpenFileStore(dir, StoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	chunks, cp, err := s.Read(context.Background(), r.ID, r.Owner, Upload, 0, 0)
	if err != nil || cp.Next != 2 || len(chunks) != 1 || string(chunks[0].Payload) != "persisted" {
		t.Fatalf("recovery chunks=%+v cp=%+v err=%v", chunks, cp, err)
	}
	if _, err = os.Stat(filepath.Join(dir, "quarantine", "broken.fhx.bad")); err != nil {
		t.Fatalf("corrupt record not quarantined: %v", err)
	}
}

func TestFileStoreRecoversCommittedDownload(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s, err := OpenFileStore(dir, StoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	r := Record{ID: "exchange_terminal_01", Owner: "alice", Operation: "echo", RequestHash: Fingerprint(nil), CreatedAt: now, ExpiresAt: now.Add(time.Hour), Upload: Checkpoint{Next: 1}, Download: Checkpoint{Next: 1}}
	if err = s.Create(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err = s.EndUpload(ctx, r.ID, r.Owner); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CommitDownload(ctx, r.ID, r.Owner, 1, [][]byte{[]byte("saved")}); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenFileStore(dir, StoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Get(ctx, r.ID, r.Owner)
	if err != nil || !got.Complete {
		t.Fatalf("recovered record complete=%v err=%v", got.Complete, err)
	}
	chunks, cp, err := s.Read(ctx, r.ID, r.Owner, Download, 0, 0)
	if err != nil || cp.Next != 2 || len(chunks) != 1 || string(chunks[0].Payload) != "saved" {
		t.Fatalf("recovered chunks=%+v cp=%+v err=%v", chunks, cp, err)
	}
}
