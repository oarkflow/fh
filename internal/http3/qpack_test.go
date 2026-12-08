package http3

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("invalid hex %q: %v", s, err)
	}
	return b
}

func TestQPACKRFC9204WireVectors(t *testing.T) {
	// RFC 9204 Appendix B style wire vectors:
	// 1. Set Dynamic Table Capacity = 220 (0x3f 0xbd 0x01)
	// 2. Insert With Name Reference (static idx 0 = :authority, value "www.example.com", 15 bytes)
	//    0xc0 (T=1, idx=0), 0x0f "www.example.com"
	// 3. Insert With Literal Name ("custom-key", "custom-value")
	//    0x4a "custom-key", 0x0c "custom-value"
	// 4. Duplicate relative index 1 (:authority = www.example.com) -> 0x01
	dec, err := NewQPACKDecoder(4096)
	if err != nil {
		t.Fatal(err)
	}

	var encStream []byte
	encStream = append(encStream, 0x3f, 0xbd, 0x01) // Set Dynamic Table Capacity = 220
	encStream = append(encStream, 0xc0, 0x0f)       // Insert With Name Ref (static 0 = :authority)
	encStream = append(encStream, "www.example.com"...)
	encStream = append(encStream, 0x4a) // Insert With Literal Name (len 10)
	encStream = append(encStream, "custom-key"...)
	encStream = append(encStream, 0x0c) // value len 12
	encStream = append(encStream, "custom-value"...)
	encStream = append(encStream, 0x01) // Duplicate relIdx 1

	inc, err := dec.FeedEncoderStream(encStream)
	if err != nil {
		t.Fatalf("FeedEncoderStream failed: %v", err)
	}
	if inc != 3 || dec.InsertCount() != 3 {
		t.Fatalf("expected InsertCount=3, got inc=%d total=%d", inc, dec.InsertCount())
	}
	if e0, ok := dec.Entry(0); !ok || e0.Name != ":authority" || e0.Value != "www.example.com" {
		t.Fatalf("unexpected entry 0: %+v ok=%v", e0, ok)
	}
	if e1, ok := dec.Entry(1); !ok || e1.Name != "custom-key" || e1.Value != "custom-value" {
		t.Fatalf("unexpected entry 1: %+v ok=%v", e1, ok)
	}
	if e2, ok := dec.Entry(2); !ok || e2.Name != ":authority" || e2.Value != "www.example.com" {
		t.Fatalf("unexpected duplicated entry 2: %+v ok=%v", e2, ok)
	}

	// Decode a Field Section referencing:
	// - Required Insert Count = 3 (encoded with maxCapacity=4096 -> maxEntries=128 -> 2*128=256 -> (3 mod 256)+1 = 4)
	// - Base = 2 (Delta Base = 1, S=1 -> base = RIC - delta - 1 = 3 - 0 - 1 = 2? No: S=1 => base = RIC - deltaBase - 1; S=0 => base = RIC + deltaBase)
	//   With S=1, deltaBase=0 => 0x80 => base = 3 - 0 - 1 = 2.
	// - Static Indexed :method=GET (static 17 -> 0xd1)
	// - Static Indexed :scheme=https (static 23 -> 0xd7)
	// - Static Indexed :path=/ (static 1 -> 0xc1)
	// - Dynamic Indexed relative 0 (base=2 -> abs = 2 - 0 - 1 = 1 => custom-key: custom-value) -> 0x80
	// - Post-Base Indexed postBase=0 (abs = base + 0 = 2 => :authority: www.example.com) -> 0x10
	// - Literal With Post-Base Name Reference postBase=0, value="api.example.com" -> 0x00, 0x0f, "api.example.com"
	section := []byte{
		0x04, 0x80, // Encoded RIC=4 (RIC=3), S=1 DeltaBase=0 (Base=2)
		0xd1,       // static :method=GET
		0xd7,       // static :scheme=https
		0xc1,       // static :path=/
		0x80,       // dynamic rel=0 -> abs=1 (custom-key: custom-value)
		0x10,       // post-base=0 -> abs=2 (:authority: www.example.com)
		0x00, 0x0f, // literal with post-base name ref 0 (:authority)
	}
	section = append(section, "api.example.com"...)

	fields, err := DecodeFieldSectionWithDecoder(section, 16<<10, 64, dec)
	if err != nil {
		t.Fatalf("DecodeFieldSectionWithDecoder failed: %v", err)
	}
	want := []Field{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/"},
		{Name: "custom-key", Value: "custom-value"},
		{Name: ":authority", Value: "www.example.com"},
		{Name: ":authority", Value: "api.example.com"},
	}
	if len(fields) != len(want) {
		t.Fatalf("got %d fields, want %d: %+v", len(fields), len(want), fields)
	}
	for i := range want {
		if fields[i] != want[i] {
			t.Fatalf("field[%d] = %+v, want %+v", i, fields[i], want[i])
		}
	}

	// RFC 9204 §2.1.2 Huffman-encoded literal string in field section (RFC 9204 Appendix B.1 / RFC 7541):
	// "www.example.com" Huffman = f1e3c2e5f23a6ba0ab90f4ff (12 bytes -> 0x8c)
	huff := mustHex(t, "0000508cf1e3c2e5f23a6ba0ab90f4ff") // RIC=0, Base=0, Literal w/ Static Name Ref 0 (:authority)
	huffFields, err := DecodeFieldSection(huff, 4096, 16)
	if err != nil {
		t.Fatalf("Huffman DecodeFieldSection failed: %v", err)
	}
	if len(huffFields) != 1 || huffFields[0].Name != ":authority" || huffFields[0].Value != "www.example.com" {
		t.Fatalf("unexpected Huffman decoded fields: %+v", huffFields)
	}
}

func TestQPACKDynamicLifecycleEvictionAndFeedback(t *testing.T) {
	enc, err := NewQPACKEncoder(256, 0)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := NewQPACKDecoder(256)
	if err != nil {
		t.Fatal(err)
	}

	// Round 1: encoder inserts custom headers and emits decoder-safe field section.
	req1 := []Field{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/v1/items"},
		{Name: "x-tenant", Value: "acme-corp"},
		{Name: "x-region", Value: "us-east-1"},
	}
	inst1, sec1, err := enc.Encode(0, req1, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	inc, err := dec.FeedEncoderStream(inst1)
	if err != nil {
		t.Fatal(err)
	}
	decFields1, err := DecodeFieldSectionWithDecoder(sec1, 16<<10, 64, dec)
	if err != nil || len(decFields1) != len(req1) {
		t.Fatalf("round 1 decode failed: len=%d err=%v", len(decFields1), err)
	}

	// Acknowledge inserts via Insert Count Increment (round 1 section had RIC=0).
	var fb []byte
	if inc > 0 {
		fb, err = appendQPACKInsertCountIncrement(fb, inc)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.FeedDecoderStream(fb); err != nil {
		t.Fatalf("FeedDecoderStream failed: %v", err)
	}

	// Round 2: encoder can now reference acknowledged dynamic entries (smaller section).
	inst2, sec2, err := enc.Encode(4, req1, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	if len(inst2) != 0 {
		if _, err := dec.FeedEncoderStream(inst2); err != nil {
			t.Fatal(err)
		}
	}
	decFields2, err := DecodeFieldSectionWithDecoder(sec2, 16<<10, 64, dec)
	if err != nil {
		t.Fatal(err)
	}
	for i := range req1 {
		if decFields2[i] != req1[i] {
			t.Fatalf("round 2 mismatch at %d: got %+v want %+v", i, decFields2[i], req1[i])
		}
	}
	if len(sec2) >= len(sec1) {
		t.Fatalf("expected round 2 section (%dB) to be smaller than round 1 (%dB) via dynamic table", len(sec2), len(sec1))
	}

	// Acknowledge stream 4's dynamic-referenced section via Section Acknowledgment,
	// then test Stream Cancellation on stream 8.
	ack4, err := appendQPACKSectionAcknowledgment(nil, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.FeedDecoderStream(ack4); err != nil {
		t.Fatalf("SectionAcknowledgment feedback failed: %v", err)
	}
	cancelFb, err := appendQPACKStreamCancellation(nil, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.FeedDecoderStream(cancelFb); err != nil {
		t.Fatalf("StreamCancellation feedback failed: %v", err)
	}

	// Force FIFO eviction by inserting many distinct headers into the 256-byte table.
	for i := 0; i < 20; i++ {
		f := []Field{
			{Name: ":method", Value: "POST"},
			{Name: fmt.Sprintf("x-hdr-%02d", i), Value: fmt.Sprintf("value-%04d", i)},
		}
		sid := uint64(8 + i*4)
		inst, sec, err := enc.Encode(sid, f, 16<<10)
		if err != nil {
			t.Fatalf("encode %d failed: %v", i, err)
		}
		if inc, err := dec.FeedEncoderStream(inst); err != nil {
			t.Fatalf("FeedEncoderStream %d failed: %v", i, err)
		} else if inc > 0 {
			ack, _ := appendQPACKInsertCountIncrement(nil, inc)
			_ = enc.FeedDecoderStream(ack)
		}
		got, err := DecodeFieldSectionWithDecoder(sec, 16<<10, 64, dec)
		if err != nil || len(got) != len(f) || got[1] != f[1] {
			t.Fatalf("eviction round %d decode failed: got=%+v err=%v", i, got, err)
		}
	}
}

func TestQPACKAdversarialInputsAndPendingFlood(t *testing.T) {
	dec, err := NewQPACKDecoder(4096)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Adversarial encoder stream payloads must return errors cleanly without panics.
	badEncoder := [][]byte{
		{0x3f, 0xff, 0xff, 0xff, 0x0f}, // capacity > maxCapacity
		{0x00},                         // duplicate relIdx 0 when table is empty
		{0xc0, 0x7f, 0xff},             // truncated string length
		{0x80, 0x01, 'a'},              // dynamic name ref 0 when table is empty
		{0x20 | 0x10, 0x01},            // set capacity 16, then...
	}
	for i, payload := range badEncoder[:4] {
		if _, err := dec.FeedEncoderStream(payload); err == nil {
			t.Fatalf("case %d: expected adversarial encoder stream to fail", i)
		}
	}

	// 2. Adversarial decoder feedback payloads.
	enc, err := NewQPACKEncoder(4096, 0)
	if err != nil {
		t.Fatal(err)
	}
	badDecoder := [][]byte{
		{0x00}, // Insert Count Increment of 0 is a QPACK_DECODER_STREAM_ERROR
		{0x01}, // Insert Count Increment exceeding insertCount
		{0x80}, // Section Acknowledgment for stream 0 when not pending (or invalid)
	}
	for i, payload := range badDecoder {
		if err := enc.FeedDecoderStream(payload); err == nil {
			t.Fatalf("bad decoder feedback %d: expected error", i)
		}
	}

	// 3. Pending section flood: > maxQPACKPendingSections unacked streams must stay bounded
	// and fall back cleanly without failing Encode.
	_, _, _ = enc.Encode(0, []Field{{Name: "x-seed", Value: "val"}}, 16<<10)
	// Acknowledge stream 0's insert so dynamic references are eligible.
	ack, _ := appendQPACKInsertCountIncrement(nil, 1)
	_ = enc.FeedDecoderStream(ack)

	for i := 0; i < maxQPACKPendingSections+64; i++ {
		sid := uint64(4 + i*4)
		_, sec, err := enc.Encode(sid, []Field{{Name: "x-seed", Value: "val"}}, 16<<10)
		if err != nil {
			t.Fatalf("pending flood encode %d failed: %v", i, err)
		}
		if len(sec) == 0 {
			t.Fatalf("empty section at %d", i)
		}
	}
	if enc.pendingSections > maxQPACKPendingSections {
		t.Fatalf("pendingSections exceeded cap: %d > %d", enc.pendingSections, maxQPACKPendingSections)
	}

	// 4. Blocked section (RequiredInsertCount > decoder.InsertCount()) must fail
	// cleanly with an error and decode once the encoder stream catches up.
	freshDec, err := NewQPACKDecoder(4096)
	if err != nil {
		t.Fatal(err)
	}
	// Encoded RIC=2 (RIC=1), Base=1 (S=0, deltaBase=0), dynamic indexed rel=0 -> abs=0.
	blockedSection := []byte{0x02, 0x00, 0x80}
	if _, err := DecodeFieldSectionWithDecoder(blockedSection, 16<<10, 64, freshDec); err == nil {
		t.Fatal("expected blocked section (RIC > InsertCount) to fail")
	}
	encInst := append([]byte{0x3f, 0xbd, 0x01, 0xc0, 0x0b}, "example.org"...)
	if _, err := freshDec.FeedEncoderStream(encInst); err != nil {
		t.Fatal(err)
	}
	unblocked, err := DecodeFieldSectionWithDecoder(blockedSection, 16<<10, 64, freshDec)
	if err != nil || len(unblocked) != 1 || unblocked[0].Name != ":authority" || unblocked[0].Value != "example.org" {
		t.Fatalf("expected unblocked section to decode after encoder stream caught up, got=%+v err=%v", unblocked, err)
	}
}

func TestQPACKConcurrentStress(t *testing.T) {
	enc, err := NewQPACKEncoder(4096, 0)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := NewQPACKDecoder(4096)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				sid := uint64((worker*25 + i) * 4)
				fields := []Field{
					{Name: ":method", Value: "GET"},
					{Name: ":path", Value: fmt.Sprintf("/item/%d", i%5)},
					{Name: "x-worker", Value: fmt.Sprintf("w-%d", worker)},
				}
				inst, sec, err := enc.Encode(sid, fields, 16<<10)
				if err != nil {
					t.Errorf("encode error: %v", err)
					return
				}
				mu.Lock()
				var inc uint64
				if len(inst) > 0 {
					inc, err = dec.FeedEncoderStream(inst)
					if err != nil {
						mu.Unlock()
						t.Errorf("FeedEncoderStream error: %v", err)
						return
					}
				}
				got, err := DecodeFieldSectionWithDecoder(sec, 16<<10, 64, dec)
				mu.Unlock()
				if err != nil || !bytes.Equal([]byte(got[0].Value), []byte("GET")) {
					t.Errorf("decode error: got=%+v err=%v", got, err)
					return
				}
				if inc > 0 {
					fb, _ := appendQPACKInsertCountIncrement(nil, inc)
					_ = enc.FeedDecoderStream(fb)
				}
				enc.DiscardPendingSection(sid)
			}
		}(g)
	}
	wg.Wait()
}
