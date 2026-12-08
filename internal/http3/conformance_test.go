package http3

import (
	"net/http"
	"testing"
)

func TestHTTP3RequestHeadValidation(t *testing.T) {
	valid := []Field{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.com"},
		{Name: ":path", Value: "/index.html"},
		{Name: "accept", Value: "*/*"},
	}
	head, err := DecodeRequestHead(valid, false)
	if err != nil {
		t.Fatalf("valid request head failed: %v", err)
	}
	if head.Method != http.MethodGet || head.Path != "/index.html" {
		t.Fatalf("unexpected decoded head: %+v", head)
	}

	cases := []struct {
		name   string
		fields []Field
		ext    bool
	}{
		{
			name: "pseudo-after-regular",
			fields: []Field{
				{Name: "accept", Value: "*/*"},
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
			},
		},
		{
			name: "duplicate-method",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":method", Value: "POST"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
			},
		},
		{
			name: "uppercase-header",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "User-Agent", Value: "test"},
			},
		},
		{
			name: "forbidden-connection-header",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "connection", Value: "keep-alive"},
			},
		},
		{
			name: "forbidden-te-non-trailers",
			fields: []Field{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/"},
				{Name: "te", Value: "gzip"},
			},
		},
		{
			name: "extended-connect-disabled",
			fields: []Field{
				{Name: ":method", Value: "CONNECT"},
				{Name: ":protocol", Value: "websocket"},
				{Name: ":scheme", Value: "https"},
				{Name: ":authority", Value: "example.com"},
				{Name: ":path", Value: "/ws"},
			},
			ext: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeRequestHead(tc.fields, tc.ext); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestQPACKRejectsDynamicTableWhenDisabled(t *testing.T) {
	// Indexed Field Line with dynamic table reference (not static: bit 6 = 0, i.e. 0x80).
	if _, err := DecodeFieldSection([]byte{0x00, 0x00, 0x80}, 4096, 64); err == nil {
		t.Fatal("expected dynamic QPACK reference to be rejected when capacity is 0")
	}
	// Non-zero Required Insert Count prefix.
	if _, err := DecodeFieldSection([]byte{0x01, 0x00, 0xc0}, 4096, 64); err == nil {
		t.Fatal("expected non-zero Required Insert Count to be rejected")
	}
}

func BenchmarkQPACKRoundTrip(b *testing.B) {
	fields := []Field{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "application/json"},
		{Name: "x-served-protocol", Value: "HTTP/3.0"},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		enc, err := EncodeFieldSection(fields, 16<<10)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := DecodeFieldSection(enc, 16<<10, 64); err != nil {
			b.Fatal(err)
		}
	}
}
